"""One agent asks another in the middle of its turn or run (``agentos.asks``).

The steps of the agent that is asked run inside the workflow of the one that asks, under a key of
their own. ``run_ask`` never fails for what goes wrong there: the one that asked gets an error
text and goes on. Two things pass through: a cancellation, which is how the run's time limit
arrives, and a paid call whose cost could not be stored, which ends the run.

* Asks run one after the other: at most ``MAX_ASKS`` a turn or run, and all of them together have
  ``ASKS_LIMIT``.
* Nothing but ``ASKED_READS`` runs, whatever an activity said about a call.
* History carries keys, codes and counts, never the request or the answer.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from agentos.activities import AgentActivities
    from agentos.asks import ASKED_READS, no_answer
    from agentos.models import (
        READ_KIND,
        AskStarted,
        StepResult,
        ToolCallRef,
        ToolResult,
        TurnContext,
    )
    from agentos.trigger_store import SPEND_NOT_STORED
    from agentos.workflows import (
        ACTIVITY_TIMEOUT,
        CUT_OFF,
        LLM_TIMEOUT,
        MAX_TOKENS_STOP,
        RETRY,
        look_timeout,
    )

MAX_ASKS = 3
ASKS_LIMIT = timedelta(minutes=5)
NO_MORE_ASKS = "Not asked: no more questions to other agents this time. Use what you have."

# Runs the wait for an answer, with the name of the agent that is asked.
Waiting = Callable[[str, Awaitable[tuple[str, bool]]], Awaitable[tuple[str, bool]]]


@dataclass
class Asks:
    """What the asks of one turn or run have used, and which agents answered."""

    made: int = 0
    left: timedelta = ASKS_LIMIT
    answered: list[str] = field(default_factory=list)


async def run_ask(
    ctx: TurnContext,
    conversation_id: str,
    step_key: str,
    position: int,
    call: ToolCallRef,
    asks: Asks,
    waiting: Waiting | None = None,
) -> ToolResult:
    """What the other agent answers to ``call``, kept as the call's output, or an error text."""
    if asks.made >= MAX_ASKS or asks.left <= timedelta(0):
        return ToolResult(call.id, NO_MORE_ASKS, is_error=True)
    asks.made += 1
    began = workflow.now()
    try:
        started: AskStarted = await workflow.execute_activity_method(
            AgentActivities.start_ask,
            args=[ctx, conversation_id, step_key, position, call],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            schedule_to_close_timeout=asks.left,
            retry_policy=RETRY,
        )
    except ActivityError as err:
        _pass_on(err)
        asks.left -= workflow.now() - began
        return ToolResult(call.id, no_answer("The other agent"), is_error=True)
    if started.ctx is None:
        asks.left -= workflow.now() - began
        return ToolResult(call.id, started.error, is_error=True)
    left = asks.left - (workflow.now() - began)
    looking = _in_time(started, left)
    answer_key, cut_short = await (waiting(started.name, looking) if waiting else looking)
    asks.left -= workflow.now() - began
    try:
        result: ToolResult = await workflow.execute_activity_method(
            AgentActivities.finish_ask,
            args=[ctx, conversation_id, call, started, answer_key, cut_short],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
    except ActivityError as err:
        _pass_on(err)
        return ToolResult(call.id, no_answer(started.name), is_error=True)
    if not result.is_error and started.ctx.agent_id not in asks.answered:
        asks.answered.append(started.ctx.agent_id)
    return result


def _pass_on(err: ActivityError) -> None:
    """Raise what is no failure of the ask."""
    unknown_cost = isinstance(err.cause, ApplicationError) and err.cause.type == SPEND_NOT_STORED
    if unknown_cost or is_cancelled_exception(err):
        raise err


async def _in_time(started: AskStarted, left: timedelta) -> tuple[str, bool]:
    """``_steps`` within ``left``. Without an answer the key is empty."""
    task = asyncio.current_task()
    assert task is not None
    cancelled_before = task.cancelling()
    limit = asyncio.timeout(left.total_seconds())
    try:
        async with limit:
            return await _steps(started)
    except TimeoutError:
        workflow.logger.info("ask too long workflow_id=%s", workflow.info().workflow_id)
    except ActivityError as err:
        # An activity cut off by a limit fails as cancelled, whichever limit it was. The run's
        # own can fall in the same moment as this one, and it is told only once.
        if task.cancelling() > cancelled_before:
            raise
        if not (limit.expired() and is_cancelled_exception(err)):
            _pass_on(err)
        workflow.logger.warning(
            "ask failed workflow_id=%s activity=%s", workflow.info().workflow_id, err.activity_type
        )
    return "", False


async def _steps(started: AskStarted) -> tuple[str, bool]:
    """The key of the step that holds the answer, and whether it was cut short. The text may be
    the runtime's own for a stop: ``finish_ask`` reads it, and hands over no such text."""
    ctx, citations = started.ctx, 0
    assert ctx is not None
    for step in range(started.max_steps):
        key = f"s{step}"
        outcome: StepResult = await workflow.execute_activity_method(
            AgentActivities.call_asked_model,
            args=[ctx, started.key, key],
            start_to_close_timeout=LLM_TIMEOUT,
            retry_policy=RETRY,
        )
        cut_off = outcome.stop_reason == MAX_TOKENS_STOP
        if not outcome.tool_calls:
            return (key, cut_off) if outcome.has_text else ("", False)
        if step == started.max_steps - 1:
            break  # no step is left to use what the reads would return
        results = []
        for call in outcome.tool_calls:
            if cut_off:
                results.append(ToolResult(call.id, CUT_OFF, is_error=True))
            elif call.problem:
                results.append(ToolResult(call.id, call.problem, is_error=True))
            elif call.kind != READ_KIND or call.name not in ASKED_READS:
                results.append(ToolResult(call.id, f"Unknown tool '{call.name}'.", is_error=True))
            else:
                read: ToolResult = await workflow.execute_activity_method(
                    AgentActivities.run_asked_read,
                    args=[ctx, started.key, call, citations + 1],
                    start_to_close_timeout=look_timeout(call.name),
                    retry_policy=RETRY,
                )
                citations += len(read.citations)
                results.append(read)
        await workflow.execute_activity_method(
            AgentActivities.append_tool_results,
            args=[ctx.tenant_id, started.key, f"{key}:results", results],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
    return "", False
