"""Read content as soon as it is chosen, and delete what nothing wants any more.

A step of the worker's schedule pass, over every served tenant. It starts a run for each
wanted scope that has no row, records how that run ended, and removes the stored pages of a
scope that stopped being wanted. It changes no workflow: the runs are the ones the nightly
schedules and the index command start. At most ``READS_PER_TENANT`` of a tenant's scopes and
``READS_PER_PASS`` over all tenants are reading at a time; the rest wait, and the tenants take
turns.

Deleting waits ``INDEX_TIMEOUT`` after the pass first saw the scope unwanted. An indexing
activity checks the grant when it begins and lasts at most that long, so by then none that
passed the check can still store a page, in this pass's run or in a scheduled one (which
has a workflow ID of its own that cannot be asked for here).
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime

from temporalio.client import Client, WorkflowExecutionStatus, WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from agentos import ids
from agentos.config import AgentsConfig, DriveGrant
from agentos.index_knowledge import start_drive_indexing, start_indexing
from agentos.knowledge.reads import DONE, FAILED, READING, KnowledgeRead, KnowledgeReadStore
from agentos.knowledge.store import KnowledgeStore
from agentos.knowledge.wanted import Wanted
from agentos.workflows import INDEX_TIMEOUT
from agentos.workflows.drive_indexing import DriveIndexingWorkflow
from agentos.workflows.indexing import IndexingWorkflow

log = logging.getLogger("agentos.knowledge.reading")

READS_PER_TENANT = 5
READS_PER_PASS = 20

NOTION = "notion"
DRIVE = "drive"

_WORKFLOWS = {
    NOTION: (IndexingWorkflow, ids.index_workflow_id),
    DRIVE: (DriveIndexingWorkflow, ids.drive_index_workflow_id),
}
_GOING = (WorkflowExecutionStatus.RUNNING, WorkflowExecutionStatus.CONTINUED_AS_NEW)
# The refusal of a run whose scope was not wanted when it checked: not a failed read.
_REFUSED = "ScopeNotGranted"


def utcnow() -> datetime:
    return datetime.now(UTC)


async def _describe(client: Client, workflow_id: str):
    """The latest run's description, or None when Temporal knows no such run."""
    try:
        return await client.get_workflow_handle(workflow_id).describe()
    except RPCError as err:
        if err.status == RPCStatusCode.NOT_FOUND:
            return None
        raise


def _error_type(err: BaseException) -> str:
    """The type name of the innermost cause; never its message."""
    while getattr(err, "cause", None) is not None:
        err = err.cause
    if isinstance(err, ApplicationError) and err.type:
        return err.type
    return type(err).__name__


class ScopeReading:
    def __init__(
        self,
        knowledge: KnowledgeStore,
        reads: KnowledgeReadStore,
        clock: Callable[[], datetime] = utcnow,
    ):
        self.knowledge = knowledge
        self.reads = reads
        self.clock = clock
        # (tenant, scope) to when this process first saw the scope unwanted. A restart only
        # makes the delete later.
        self._unwanted: dict[tuple[str, str], datetime] = {}
        # The tenant that last got a start: the next pass gives the one after it the first turn.
        self._last_started: str | None = None

    async def run(
        self,
        client: Client,
        tenants: Sequence[tuple[AgentsConfig, Wanted]],
        reread: Callable[[AgentsConfig], Awaitable[Wanted]],
    ) -> None:
        """One pass: each tenant's ended runs and unused content, then new runs, one per
        tenant in turn. ``reread`` gives a tenant's wanted scopes again, before a delete."""
        order = [config.tenant_id for config, _ in tenants]
        first = order.index(self._last_started) + 1 if self._last_started in order else 0
        waiting: dict[str, list[tuple[AgentsConfig, str, str, str | DriveGrant]]] = {}
        going: dict[str, int] = {}
        followed = 0
        for config, wanted in [*tenants[first:], *tenants[:first]]:
            tenant_id = config.tenant_id
            try:
                rows = await self.reads.all(tenant_id)
                reading = sorted(
                    (r for r in rows.values() if r.state == READING),
                    key=lambda r: r.started_at,
                )
                keep = wanted.scopes()
                due = [r for r in reading if r.scope in keep]
                due = due[: min(READS_PER_TENANT, READS_PER_PASS - followed)]
                followed += len(due)
                ended = 0
                for row in due:
                    ended += await self._follow_logged(client, config, row, wanted)
                # Unwanted ones count until deleted, unless nothing may be deleted.
                going[tenant_id] = (
                    sum(1 for r in reading if r.scope in keep or wanted.complete) - ended
                )
                waiting[tenant_id] = await self._not_started(config, wanted, rows)
                if wanted.complete:
                    for scope, row in rows.items():
                        if scope not in keep:
                            await self._forget_logged(client, config, row, reread)
            except Exception as err:  # noqa: BLE001 - one tenant never stops the pass
                log.error(
                    "tenant_id=%s content not read error_type=%s", tenant_id, type(err).__name__
                )
        await self._start_in_turn(client, waiting, going)

    async def _not_started(
        self, config: AgentsConfig, wanted: Wanted, rows: dict[str, KnowledgeRead]
    ) -> list[tuple[AgentsConfig, str, str, str | DriveGrant]]:
        """The wanted scopes that need a run. A published scope read before rows were kept is
        recorded as done, so no deploy reads everything again."""
        tenant_id = config.tenant_id
        stored: set[str] = set()
        if wanted.published - set(rows):
            stored = set(await self.knowledge.scopes(tenant_id))
        roots = [(scope, NOTION, root) for scope, root in wanted.notion.items()]
        roots += [(scope, DRIVE, grant) for scope, grant in wanted.drive.items()]
        found = []
        for scope, connector, root in roots:
            self._unwanted.pop((tenant_id, scope), None)
            row = rows.get(scope)
            if row is None and scope in wanted.published and scope in stored:
                now = self.clock()
                await self.reads.put(KnowledgeRead(tenant_id, scope, connector, DONE, now))
            elif row is None or (row.state == FAILED and row.error == _REFUSED):
                found.append((config, scope, connector, root))
        return found

    async def _start_in_turn(
        self,
        client: Client,
        waiting: dict[str, list[tuple[AgentsConfig, str, str, str | DriveGrant]]],
        going: dict[str, int],
    ) -> None:
        total = sum(going.values())
        while any(waiting.values()) and total < READS_PER_PASS:
            for tenant_id, queue in waiting.items():
                if going[tenant_id] >= READS_PER_TENANT:
                    queue.clear()
                if not queue or total >= READS_PER_PASS:
                    continue
                config, scope, connector, root = queue.pop(0)
                try:
                    await self._start(client, config, scope, connector, root)
                except Exception as err:  # noqa: BLE001 - one scope never stops the others
                    log.error(
                        "tenant_id=%s scope=%s read not started error_type=%s",
                        tenant_id,
                        scope,
                        type(err).__name__,
                    )
                    continue
                going[tenant_id] += 1
                total += 1
                self._last_started = tenant_id

    async def _follow_logged(
        self, client: Client, config: AgentsConfig, row: KnowledgeRead, wanted: Wanted
    ) -> bool:
        """True when the row is no longer reading."""
        roots = wanted.notion if row.connector == NOTION else wanted.drive
        try:
            return await self._follow(client, config, row, roots[row.scope])
        except Exception as err:  # noqa: BLE001 - one scope never stops the others
            log.error(
                "tenant_id=%s scope=%s read step failed error_type=%s",
                row.tenant_id,
                row.scope,
                type(err).__name__,
            )
            return False

    async def _forget_logged(
        self,
        client: Client,
        config: AgentsConfig,
        row: KnowledgeRead,
        reread: Callable[[AgentsConfig], Awaitable[Wanted]],
    ) -> None:
        try:
            await self._forget(client, config, row, reread)
        except Exception as err:  # noqa: BLE001 - one scope never stops the others
            log.error(
                "tenant_id=%s scope=%s unused content not deleted error_type=%s",
                row.tenant_id,
                row.scope,
                type(err).__name__,
            )

    async def _start(
        self,
        client: Client,
        config: AgentsConfig,
        scope: str,
        connector: str,
        root: str | DriveGrant,
    ) -> None:
        start = start_indexing if connector == NOTION else start_drive_indexing
        await start(client, config, roots={scope: root})
        await self.reads.put(
            KnowledgeRead(config.tenant_id, scope, connector, READING, self.clock())
        )
        log.info("read started tenant_id=%s scope=%s", config.tenant_id, scope)

    async def _follow(
        self, client: Client, config: AgentsConfig, row: KnowledgeRead, root: str | DriveGrant
    ) -> bool:
        """Record how the run ended, and say it ended; a run Temporal does not know is
        started again."""
        workflow, workflow_id_for = _WORKFLOWS[row.connector]
        workflow_id = workflow_id_for(row.tenant_id, row.scope)
        found = await _describe(client, workflow_id)
        if found is None:
            await self._start(client, config, row.scope, row.connector, root)
            return False
        if found.status in _GOING:
            return False
        state, failed_items, error = FAILED, 0, found.status.name.lower()
        if found.status in (WorkflowExecutionStatus.COMPLETED, WorkflowExecutionStatus.FAILED):
            handle = client.get_workflow_handle_for(workflow.run, workflow_id, run_id=found.run_id)
            try:
                summary = await handle.result()
            except WorkflowFailureError as err:
                error = _error_type(err)
            else:
                if summary.root_gone:
                    error = "root_gone"
                elif summary.deferred:
                    error = "budget"  # or the content limit: left for the nightly run
                else:
                    state, failed_items, error = DONE, summary.failed, None
        await self.reads.put(
            KnowledgeRead(
                row.tenant_id,
                row.scope,
                row.connector,
                state,
                row.started_at,
                self.clock() if state == DONE and not failed_items else None,
                failed_items,
                error,
            )
        )
        log.info(
            "read ended tenant_id=%s scope=%s state=%s error_type=%s",
            row.tenant_id,
            row.scope,
            state,
            error,
        )
        return True

    async def _forget(
        self,
        client: Client,
        config: AgentsConfig,
        row: KnowledgeRead,
        reread: Callable[[AgentsConfig], Awaitable[Wanted]],
    ) -> None:
        now = self.clock()
        since = self._unwanted.setdefault((row.tenant_id, row.scope), now)
        if now - since < INDEX_TIMEOUT:
            return
        _, workflow_id_for = _WORKFLOWS[row.connector]
        found = await _describe(client, workflow_id_for(row.tenant_id, row.scope))
        if found is not None and found.status in _GOING:
            return
        # Publishing may have happened since the pass read the grants.
        fresh = await reread(config)
        if not fresh.complete or row.scope in fresh.scopes():
            return
        pages = await self.knowledge.delete_scope(row.tenant_id, row.scope)
        await self.knowledge.clear_scope_health(row.tenant_id, row.scope)
        await self.reads.delete(row.tenant_id, row.scope)
        del self._unwanted[(row.tenant_id, row.scope)]
        log.info(
            "unused content deleted tenant_id=%s scope=%s pages=%d",
            row.tenant_id,
            row.scope,
            pages,
        )
