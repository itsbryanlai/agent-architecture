"""Finding what a decision makes wrong, inside the workflow that asks for it.

``find_places`` never fails for what goes wrong in one step: the search goes on with the next, and
what was checked says so. It fails only when that cannot be stored. The best matches are read and
judged before anything else is looked for, so a search that runs out of time has done what matters
most. What was found by then is counted and kept.

* A run that was replaced, or whose agent may not work any more, ends: ``FindOutcome.ended``.
* When the model may not be asked any more, documents are still opened, so each match is shown as
  one that nobody judged.
* History carries the IDs in ``FindRef``, codes and counts, never what a document or a decision says.
"""

import asyncio
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from agentos.rollout_activities import (
        ENDINGS,
        FindCounts,
        FindRef,
        FindStep,
        RolloutActivities,
    )
    from agentos.rollout_store import RANK_EXACT, RANK_MEANING, RANK_WEAK
    from agentos.workflows import RETRY

FIND_LIMIT = timedelta(minutes=30)
PEOPLE_LIMIT = timedelta(minutes=2)
# A step ends by itself after about a minute, and one document or one model call later.
STEP_TIMEOUT = timedelta(minutes=5)
STEP_HEARTBEAT = timedelta(seconds=60)
TIME = "time"


@dataclass
class FindOutcome:
    """How a search ended. ``ended`` is set, to one of ``ENDINGS``, when the run may not go on:
    there is nothing to show then. ``cut`` says what ended it early or failed on the way."""

    ended: str = ""
    counts: FindCounts = field(default_factory=FindCounts)
    cut: list[str] = field(default_factory=list)


class StepEnded(Exception):
    """A step says that the run may not go on; ``code`` is one of ``ENDINGS``."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


async def find_places(ref: FindRef, limit: timedelta = FIND_LIMIT) -> FindOutcome:
    """Find and judge every place that the run's decision makes wrong, and store them with what
    was checked. However it ends, what was read is in the audit log, once."""
    try:
        outcome = await _find(ref, limit)
    except (asyncio.CancelledError, ActivityError):
        with suppress(ActivityError):
            await run_step(RolloutActivities.record_reading, ref, True)
        raise
    await run_step(RolloutActivities.record_reading, ref, bool(outcome.ended))
    return outcome


async def _find(ref: FindRef, limit: timedelta) -> FindOutcome:
    cut: list[str] = []
    try:
        if not await _in_time(_search(ref, cut), limit):
            cut.append(TIME)
        counts: FindCounts = await run_step(RolloutActivities.finish_finding, ref, cut)
        if ref.draft_version is None:  # a test shows nobody
            await _in_time(_repeat(RolloutActivities.find_people, cut, ref), PEOPLE_LIMIT)
    except StepEnded as end:
        return FindOutcome(ended=end.code, cut=cut)
    return FindOutcome(counts=counts, cut=cut)


async def _search(ref: FindRef, cut: list[str]) -> None:
    steps = RolloutActivities
    await _repeat(steps.scan_stored_text, cut, ref)
    await _repeat(steps.read_lists, cut, ref)
    stop = await _open_and_judge(ref, cut, RANK_EXACT, "")
    await _repeat(steps.read_items, cut, ref)
    stop = await _open_and_judge(ref, cut, RANK_EXACT, stop)
    stop = await _open_and_judge(ref, cut, RANK_WEAK, stop)
    if not stop:
        stop = await _repeat(steps.find_by_meaning, cut, ref)
        await _open_and_judge(ref, cut, RANK_MEANING, stop)


async def _open_and_judge(ref: FindRef, cut: list[str], rank: int, stop: str) -> str:
    """Open what was found, of ``rank`` or better, and judge it while the model may be asked.
    Returns why it may not, if so."""
    more = True
    while more:
        opened = await _try(RolloutActivities.open_documents, cut, ref, rank)
        more = opened is not None and opened.left
        if not stop:
            stop = await _repeat(RolloutActivities.judge_documents, cut, ref)
    return stop


async def _repeat(step: Callable, cut: list[str], *args: Any) -> str:
    """Run a step until nothing of its kind is left. Returns why it stopped before, if so."""
    while True:
        done = await _try(step, cut, *args)
        if done is None or not done.left:
            return "" if done is None else done.stop


async def _try(step: Callable, cut: list[str], *args: Any) -> FindStep | None:
    """One step, or None when it failed for good, which ``cut`` then names."""
    try:
        done: FindStep = await run_step(step, *args)
    except ActivityError as err:
        if is_cancelled_exception(err):
            raise
        workflow.logger.warning(
            "finding step failed workflow_id=%s activity=%s",
            workflow.info().workflow_id,
            err.activity_type,
        )
        cut.append(err.activity_type)
        return None
    if done.stop:
        cut.append(done.stop)
    return done


async def run_step(step: Callable, *args: Any) -> Any:
    try:
        return await workflow.execute_activity_method(
            step,
            args=list(args),
            start_to_close_timeout=STEP_TIMEOUT,
            heartbeat_timeout=STEP_HEARTBEAT,
            retry_policy=RETRY,
        )
    except ActivityError as err:
        if isinstance(err.cause, ApplicationError) and err.cause.type in ENDINGS:
            raise StepEnded(err.cause.type) from err
        raise


async def _in_time(work, limit: timedelta) -> bool:
    """Whether ``work`` ended within ``limit``. A cancellation from outside passes through."""
    task = asyncio.current_task()
    assert task is not None
    cancelled_before = task.cancelling()
    timer = asyncio.timeout(limit.total_seconds())
    try:
        async with timer:
            await work
    except TimeoutError:
        return False
    except ActivityError as err:
        # An activity that the limit cut off fails as cancelled.
        if task.cancelling() > cancelled_before or not timer.expired():
            raise
        if not is_cancelled_exception(err):
            raise
        return False
    return True
