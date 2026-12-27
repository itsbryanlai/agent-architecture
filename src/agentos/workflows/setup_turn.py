"""SetupTurnWorkflow: answers one message of setup by conversation.

One workflow a turn, named by the turn, so a turn never runs twice and an old conversation
never pins old code. History carries the turn's reference, step numbers, tool names and call
IDs; what was said stays in Postgres.

The turn ends in one of two ways, and always with its row closed: answered (``waiting``: the
person writes next) or ``failed`` (the page offers to try again). A turn that takes longer than
``TURN_LIMIT`` is closed as failed; an activity still running then finds that the turn moved
on, and writes nothing.
"""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from agentos.setup_activities import MAX_STEPS, SetupActivities, SetupStep
    from agentos.setup_store import FAILED, WAITING, SetupTurnRef
    from agentos.workflows import ACTIVITY_TIMEOUT, RETRY, look_timeout

# A person is waiting: one retry, and each attempt well inside the turn's own limit.
SETUP_ACTIVITY_TIMEOUT = timedelta(seconds=60)
SETUP_RETRY = RetryPolicy(maximum_attempts=2, initial_interval=timedelta(seconds=1))
TURN_LIMIT = timedelta(minutes=3)


@workflow.defn(name="SetupTurnWorkflow")
class SetupTurnWorkflow:
    @workflow.run
    async def run(self, turn: SetupTurnRef) -> str:
        """The state the turn was closed in."""
        try:
            await asyncio.wait_for(self._answer(turn), TURN_LIMIT.total_seconds())
        except asyncio.CancelledError:
            await self._close(turn, FAILED)
            raise
        except Exception as err:  # noqa: BLE001 - whatever failed, the person may try again
            workflow.logger.warning(
                "setup turn failed tenant_id=%s agent_id=%s workflow_id=%s error_type=%s",
                turn.tenant_id,
                turn.agent_id,
                workflow.info().workflow_id,
                type(err).__name__,
            )
            await self._close(turn, FAILED)
            return FAILED
        await self._close(turn, WAITING)
        return WAITING

    async def _answer(self, turn: SetupTurnRef) -> None:
        for step in range(MAX_STEPS):
            asked: SetupStep = await workflow.execute_activity_method(
                SetupActivities.setup_step,
                args=[turn, step],
                start_to_close_timeout=SETUP_ACTIVITY_TIMEOUT,
                retry_policy=SETUP_RETRY,
            )
            if not asked.calls:
                return
            for call in asked.calls:
                await workflow.execute_activity_method(
                    SetupActivities.setup_tool,
                    args=[turn, step, call.id],
                    start_to_close_timeout=max(SETUP_ACTIVITY_TIMEOUT, look_timeout(call.name)),
                    retry_policy=SETUP_RETRY,
                )

    async def _close(self, turn: SetupTurnRef, state: str) -> None:
        await workflow.execute_activity_method(
            SetupActivities.finish_setup_turn,
            args=[turn, state],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
