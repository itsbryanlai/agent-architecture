"""Listing what a decision affects: from the tag in a Slack thread to the list in that thread.

One run answers one tag. It takes the thread, reads it, asks the person who tagged once when the
thread doesn't say what changes from what to what, looks for the places (``find_places``) and
posts them.

* Which run owns a thread is a row, not this workflow's ID. A run that another one replaced meets
  a closed row at its next step and ends there, before it posts anything.
* The question waits a day. Each hour the run looks whether it may still wait.
* However a run ends, its last step deletes the words of the thread and says why there is no list.
* History carries IDs, codes and counts, never what was said or found.
"""

import asyncio
from contextlib import suppress
from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    # Read from the sandbox's own modules when the run's ``TurnContext`` is decoded.
    from agentos import models as _models  # noqa: F401
    from agentos.decision_activities import (
        CUT_OFF,
        EXPIRED,
        FAILED,
        LISTED,
        Began,
        DecisionActivities,
        ReadStep,
        RolloutStart,
    )
    from agentos.rollout_activities import FindRef
    from agentos.rollout_store import BUSY, STARTED
    from agentos.workflows.finding import StepEnded, find_places, run_step

ANSWER_FOR = timedelta(hours=24)
LOOK_EVERY = timedelta(hours=1)


@workflow.defn
class RolloutWorkflow:
    def __init__(self) -> None:
        self._answers: list[str] = []

    @workflow.signal
    def decision_given(self, answer_id: str) -> None:
        """The person sent the form; ``answer_id`` names the row with its values."""
        self._answers.append(answer_id)

    @workflow.run
    async def run(self, start: RolloutStart) -> str:
        """Returns how it ended, as a code."""
        ref = FindRef(start.ctx.tenant_id, workflow.info().workflow_id)
        steps = DecisionActivities
        try:
            began: Began = await run_step(steps.begin_rollout, ref, start)
            while began.outcome == BUSY:
                if await run_step(steps.say_busy, ref, start, began.other):
                    return BUSY
                began = await run_step(steps.begin_rollout, ref, start)
            if began.outcome != STARTED:
                return began.outcome
            if began.other:
                with suppress(ActivityError):  # its own run closes it too, within the hour
                    await run_step(steps.close_question, ref, began.other)
            code = await self._work(ref)
        except StepEnded as end:
            code = end.code
        except asyncio.CancelledError:
            await self._end(ref, start, FAILED)
            raise
        except ActivityError as err:
            await self._end(ref, start, FAILED)
            if is_cancelled_exception(err):
                raise
            return FAILED
        await self._end(ref, start, code)
        return code

    async def _end(self, ref: FindRef, start: RolloutStart, code: str) -> None:
        """Nothing is left to do for a run whose end can't be said; its row is closed first."""
        try:
            await run_step(DecisionActivities.end_rollout, ref, start, code)
        except (ActivityError, StepEnded):
            workflow.logger.warning(
                "end of the run not said workflow_id=%s code=%s", workflow.info().workflow_id, code
            )

    async def _work(self, ref: FindRef) -> str:
        steps = DecisionActivities
        while True:
            read: ReadStep = await run_step(steps.read_thread, ref)
            if not read.left:
                break
            if read.wait_seconds:
                await workflow.sleep(read.wait_seconds)
        if not await run_step(steps.understand_decision, ref):
            await run_step(steps.ask_decision, ref)
            if not await self._answered(ref):
                return EXPIRED
        found = await find_places(ref)
        if found.ended:
            return found.ended
        try:
            await run_step(steps.post_list, ref)
        except ActivityError as err:
            if is_cancelled_exception(err):
                raise
            return CUT_OFF
        return LISTED

    async def _answered(self, ref: FindRef) -> bool:
        """Wait for the values of the form. False when nobody gave any in time."""
        until = workflow.now() + ANSWER_FOR
        while (left := until - workflow.now()) > timedelta(0):
            with suppress(asyncio.TimeoutError):
                await workflow.wait_condition(
                    lambda: bool(self._answers), timeout=min(left, LOOK_EVERY)
                )
            if not self._answers:
                await run_step(DecisionActivities.check_question, ref)
            elif await run_step(DecisionActivities.take_answer, ref, self._answers.pop(0)):
                return True
        return False
