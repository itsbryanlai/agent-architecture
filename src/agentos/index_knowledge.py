"""Index each agent's granted Notion pages and Drive folders/files, now or on a nightly schedule.

    uv run python -m agentos.index_knowledge             # start one run per scope
    uv run python -m agentos.index_knowledge --wait      # ... and wait for each summary
    uv run python -m agentos.index_knowledge --schedule  # nightly runs at 03:00 UTC
    uv run python -m agentos.index_knowledge --tenant acme  # only one tenant
    uv run python -m agentos.index_knowledge --confirm-gone # delete the index of a root
                                                            # that is gone, without waiting

Needs a running worker (``uv run python -m agentos.worker``), which does the
reading and embedding with its own Notion token, Drive account and Qwen key.
This command only asks Temporal to start the work and never reads a token itself.

Indexing calls the embeddings endpoint, so it spends embedding credit; pages
and files whose content has not changed are not embedded again.

One run starts per distinct granted scope of each tenant, Notion and Drive alike:
two agents of the same tenant granted the same root share one run. A run that is
already going is not started twice. Schedules are planned and deleted per tenant,
by that tenant's ID prefix, so one tenant's command never touches another's.

The worker ensures every served tenant's schedules automatically, at start-up
and when its grants change (``agentos.schedules``); ``--schedule`` is a manual
repair.

A scope whose root is gone or unshared is not deleted by one run: the owner is told, and
the index is deleted when three nightly runs in a row find the root gone. ``--confirm-gone``
is the admin's way to delete it now. It changes nothing for a scope whose root is back.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime

from psycopg_pool import AsyncConnectionPool
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleCalendarSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleRange,
    ScheduleSpec,
    ScheduleUpdate,
    WorkflowHandle,
)
from temporalio.common import WorkflowIDConflictPolicy

from agentos import ids
from agentos.agent_store import AgentStore, PostgresAgentStore, with_published_agents
from agentos.config import (
    KEY_SOURCE_DB,
    TASK_QUEUE,
    AgentsConfig,
    DriveGrant,
    Settings,
    load_settings,
)
from agentos.grant_picks import GrantPickStore, PostgresGrantPickStore
from agentos.knowledge.store import KnowledgeStore, PostgresKnowledgeStore
from agentos.knowledge.wanted import Wanted, wanted_scopes
from agentos.temporal_client import build_temporal_client
from agentos.tenant_store import load_stored_tenants
from agentos.tenants import granted_drive_roots, granted_roots
from agentos.workflows.drive_indexing import DriveIndexingWorkflow
from agentos.workflows.indexing import IndexingWorkflow

__all__ = [
    "apply_drive_schedules",
    "apply_schedules",
    "granted_roots",
    "plan_schedules",
    "schedule_ids",
    "start_drive_indexing",
    "start_indexing",
]


async def start_indexing(
    client: Client,
    agents: AgentsConfig,
    confirm_gone: bool = False,
    roots: dict[str, str] | None = None,
) -> list[tuple[str, WorkflowHandle]]:
    """Start one IndexingWorkflow per distinct scope; reuse a run already going.

    With ``confirm_gone``, a run that finds its scope's root page gone deletes the scope's
    index at once instead of waiting for repeated runs. A run already going is reused as it is.
    ``roots`` names the scopes instead of the published grants of ``agents``.
    """
    started = []
    for scope, root in (granted_roots(agents) if roots is None else roots).items():
        workflow_id = ids.index_workflow_id(agents.tenant_id, scope)
        handle = await client.start_workflow(
            IndexingWorkflow.run,
            args=[agents.tenant_id, scope, root, *_FRESH_RUN, confirm_gone],
            id=workflow_id,
            task_queue=TASK_QUEUE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
        started.append((workflow_id, handle))
    return started


# The walk state of a run that has only begun: nothing seen, no start time, no parents.
_FRESH_RUN = (None, None, None, 0, 0, None, None, 0)


@dataclass
class SchedulePlan:
    """Which nightly schedules to create, update and delete (by schedule ID)."""

    create: list[str] = field(default_factory=list)
    update: list[str] = field(default_factory=list)
    delete: list[str] = field(default_factory=list)
    purged: list[str] = field(default_factory=list)  # scopes whose stored rows were deleted


def plan_schedules(
    agents: AgentsConfig, existing_ids: list[str], roots: dict[str, str] | None = None
) -> SchedulePlan:
    """One schedule per granted scope; stale ones of this tenant are deleted.

    ``existing_ids`` is every schedule ID that exists. Only IDs with this
    tenant's index-schedule prefix are considered, so other schedules are
    never touched.
    """
    prefix = ids.index_schedule_id(agents.tenant_id, "")
    roots = granted_roots(agents) if roots is None else roots
    wanted = [ids.index_schedule_id(agents.tenant_id, scope) for scope in roots]
    ours = {i for i in existing_ids if i.startswith(prefix)}
    return SchedulePlan(
        create=[i for i in wanted if i not in ours],
        update=[i for i in wanted if i in ours],
        delete=sorted(ours - set(wanted)),
    )


def _schedule(agents: AgentsConfig, scope: str, root: str) -> Schedule:
    return Schedule(
        action=ScheduleActionStartWorkflow(
            IndexingWorkflow.run,
            args=[agents.tenant_id, scope, root],
            id=ids.index_workflow_id(agents.tenant_id, scope),
            task_queue=TASK_QUEUE,
        ),
        # Every day at 03:00 UTC; a run still going when the next is due is skipped.
        spec=ScheduleSpec(
            calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(3)], minute=[ScheduleRange(0)])]
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )


async def schedule_ids(client: Client) -> list[str]:
    """Every schedule there is, of every tenant."""
    return [s.id async for s in await client.list_schedules()]


async def apply_schedules(
    client: Client,
    agents: AgentsConfig,
    store: KnowledgeStore | None = None,
    wanted: Wanted | None = None,
    existing: list[str] | None = None,
) -> SchedulePlan:
    """Create or update one nightly schedule per granted scope and delete stale ones.

    With a ``store``, the stored pages of every scope of this tenant that is
    no longer granted are deleted too, so a revoked grant leaves no rows.
    ``wanted`` names the scopes instead of the published grants of ``agents``, ``existing``
    the schedule IDs there are, for a caller that listed them.
    """
    roots = granted_roots(agents) if wanted is None else wanted.notion
    drive_roots = granted_drive_roots(agents) if wanted is None else wanted.drive
    if existing is None:
        existing = await schedule_ids(client)
    plan = plan_schedules(agents, existing, roots)
    for scope, root in roots.items():
        schedule_id = ids.index_schedule_id(agents.tenant_id, scope)
        schedule = _schedule(agents, scope, root)
        if schedule_id in plan.create:
            await client.create_schedule(schedule_id, schedule)
        elif schedule_id in plan.update:
            await client.get_schedule_handle(schedule_id).update(
                lambda _input, schedule=schedule: ScheduleUpdate(schedule=schedule)
            )
    for schedule_id in plan.delete:
        await client.get_schedule_handle(schedule_id).delete()
    if store is not None:
        # A stored scope is kept while any agent grants it, whether it is a Notion page
        # or a Drive folder/file; only a scope neither connector grants any more is purged.
        granted = set(roots) | set(drive_roots)
        for scope in await store.scopes(agents.tenant_id):
            if scope not in granted:
                await store.delete_scope(agents.tenant_id, scope)
                plan.purged.append(scope)
    return plan


# The walk state of a Drive run that has only begun: nothing seen, no counts, no start
# time, a complete walk so far, no error code.
_DRIVE_FRESH_RUN = (None, None, None, 0, 0, 0, 0, 0, None, False, True, False, None, None)


async def start_drive_indexing(
    client: Client,
    agents: AgentsConfig,
    confirm_gone: bool = False,
    roots: dict[str, DriveGrant] | None = None,
) -> list[tuple[str, WorkflowHandle]]:
    """Start one DriveIndexingWorkflow per distinct Drive scope; reuse a run already going.

    With ``confirm_gone``, a run that finds its scope's root gone or unreadable deletes the
    scope's index at once instead of waiting for repeated runs. ``roots`` names the scopes
    instead of the published grants of ``agents``.
    """
    started = []
    for scope, grant in (granted_drive_roots(agents) if roots is None else roots).items():
        workflow_id = ids.drive_index_workflow_id(agents.tenant_id, scope)
        handle = await client.start_workflow(
            DriveIndexingWorkflow.run,
            args=[agents.tenant_id, scope, grant.id, *_DRIVE_FRESH_RUN, confirm_gone],
            id=workflow_id,
            task_queue=TASK_QUEUE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
        started.append((workflow_id, handle))
    return started


def plan_drive_schedules(
    agents: AgentsConfig,
    existing_ids: list[str],
    roots: dict[str, DriveGrant] | None = None,
) -> SchedulePlan:
    """One nightly schedule per granted Drive scope; stale ones of this tenant are deleted.

    Only IDs with this tenant's Drive-index-schedule prefix are considered.
    """
    prefix = ids.drive_index_schedule_id(agents.tenant_id, "")
    roots = granted_drive_roots(agents) if roots is None else roots
    wanted = [ids.drive_index_schedule_id(agents.tenant_id, scope) for scope in roots]
    ours = {i for i in existing_ids if i.startswith(prefix)}
    return SchedulePlan(
        create=[i for i in wanted if i not in ours],
        update=[i for i in wanted if i in ours],
        delete=sorted(ours - set(wanted)),
    )


def _drive_schedule(agents: AgentsConfig, scope: str, root_id: str) -> Schedule:
    return Schedule(
        action=ScheduleActionStartWorkflow(
            DriveIndexingWorkflow.run,
            args=[agents.tenant_id, scope, root_id],
            id=ids.drive_index_workflow_id(agents.tenant_id, scope),
            task_queue=TASK_QUEUE,
        ),
        # Every day at 03:00 UTC, like the Notion walk; a run still going is skipped.
        spec=ScheduleSpec(
            calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(3)], minute=[ScheduleRange(0)])]
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )


async def apply_drive_schedules(
    client: Client,
    agents: AgentsConfig,
    wanted: Wanted | None = None,
    existing: list[str] | None = None,
) -> SchedulePlan:
    """Create or update one nightly schedule per granted Drive scope and delete stale ones.

    Stored Drive pages of revoked scopes are purged by ``apply_schedules`` (which keeps a
    scope granted by either connector), so this only manages the schedules.
    """
    roots = granted_drive_roots(agents) if wanted is None else wanted.drive
    if existing is None:
        existing = await schedule_ids(client)
    plan = plan_drive_schedules(agents, existing, roots)
    for scope, grant in roots.items():
        schedule_id = ids.drive_index_schedule_id(agents.tenant_id, scope)
        schedule = _drive_schedule(agents, scope, grant.id)
        if schedule_id in plan.create:
            await client.create_schedule(schedule_id, schedule)
        elif schedule_id in plan.update:
            await client.get_schedule_handle(schedule_id).update(
                lambda _input, schedule=schedule: ScheduleUpdate(schedule=schedule)
            )
    for schedule_id in plan.delete:
        await client.get_schedule_handle(schedule_id).delete()
    return plan


@asynccontextmanager
async def open_store(settings: Settings) -> AsyncIterator[KnowledgeStore]:
    """The knowledge store, over the same database the worker uses."""
    pool = AsyncConnectionPool(settings.require("database_url"), open=False, **settings.pool_args())
    await pool.open()
    try:
        yield PostgresKnowledgeStore(pool)
    finally:
        await pool.close()


@asynccontextmanager
async def open_agent_store(settings: Settings) -> AsyncIterator[AgentStore]:
    """The agent store, over the same database the worker uses."""
    pool = AsyncConnectionPool(settings.require("database_url"), open=False, **settings.pool_args())
    await pool.open()
    try:
        yield PostgresAgentStore(pool)
    finally:
        await pool.close()


@asynccontextmanager
async def open_pick_store(settings: Settings) -> AsyncIterator[GrantPickStore]:
    """The grant picks, over the same database the worker uses."""
    pool = AsyncConnectionPool(settings.require("database_url"), open=False, **settings.pool_args())
    await pool.open()
    try:
        yield PostgresGrantPickStore(pool)
    finally:
        await pool.close()


async def run(
    wait: bool, schedule: bool, tenant: str | None = None, confirm_gone: bool = False
) -> None:
    settings = load_settings()
    tenants = await load_stored_tenants(settings.require("database_url"))
    if tenant is not None and tenant not in tenants.tenants:
        raise SystemExit(f"unknown tenant '{tenant}'; configured: {', '.join(tenants.tenants)}")
    selected = [tenants.tenants[tenant]] if tenant else list(tenants.tenants.values())
    # Grants come from each tenant's published agents, not from the YAML file.
    wanted: dict[str, Wanted] = {}
    async with open_agent_store(settings) as agent_store:
        if schedule:
            # A draft's chosen content is scheduled and kept too, as the worker does.
            async with open_pick_store(settings) as picks:
                for config in selected:
                    wanted[config.tenant_id] = await wanted_scopes(
                        agent_store, picks, config, datetime.now(UTC)
                    )
        selected = [await with_published_agents(agent_store, config) for config in selected]
    empty = [config.tenant_id for config in selected if not config.agents]
    if empty:
        # An empty published set would read as "every grant revoked" and delete
        # the tenant's schedules and stored pages.
        raise SystemExit(
            f"tenant(s) {', '.join(empty)} have no published agents. "
            "Run `uv run python -m agentos.agent_store import` first."
        )
    if not schedule and not any(granted_roots(a) or granted_drive_roots(a) for a in selected):
        print("No published agent has a Notion page or Drive grant, so there is nothing to index.")
        return
    async with AsyncExitStack() as stack:
        pool = None
        if settings.key_source == KEY_SOURCE_DB:
            pool = await stack.enter_async_context(
                AsyncConnectionPool(
                    settings.require("database_url"), open=False, **settings.pool_args()
                )
            )
        client = await build_temporal_client(settings, pool=pool)
        if schedule:
            # Every selected tenant is planned, including one with no grants left,
            # so its stale schedules and stored pages are deleted.
            async with open_store(settings) as store:
                for agents in selected:
                    keep = wanted[agents.tenant_id]
                    plan = await apply_schedules(client, agents, store, keep)
                    drive_plan = await apply_drive_schedules(client, agents, keep)
                    for label, items in (
                        ("created schedule", plan.create + drive_plan.create),
                        ("updated schedule", plan.update + drive_plan.update),
                        ("deleted schedule", plan.delete + drive_plan.delete),
                        ("deleted stored pages of", plan.purged),
                    ):
                        for item in items:
                            print(f"{label} {item}")
            return
        started = []
        drive_started = []
        for agents in selected:
            started += await start_indexing(client, agents, confirm_gone)
            drive_started += await start_drive_indexing(client, agents, confirm_gone)
        for workflow_id, _ in started + drive_started:
            print(f"started {workflow_id}")
        if wait:
            for workflow_id, handle in started:
                summary = await handle.result()
                print(
                    f"{workflow_id}: pages={summary.pages} changed={summary.changed} "
                    f"skipped={summary.skipped} failed={summary.failed} pruned={summary.pruned}"
                    + (" root-gone" if summary.root_gone else "")
                )
            for workflow_id, handle in drive_started:
                summary = await handle.result()
                print(
                    f"{workflow_id}: files={summary.files} changed={summary.changed} "
                    f"skipped={summary.skipped_type} deferred={summary.deferred} "
                    f"failed={summary.failed} pruned={summary.pruned}"
                    + (" root-gone" if summary.root_gone else "")
                    + (" capped" if summary.capped else "")
                )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Index the Notion pages and Drive folders/files granted to agents. Needs a "
            "running worker. Indexing spends embedding credit; unchanged pages and files "
            "are not embedded again."
        )
    )
    parser.add_argument("--wait", action="store_true", help="wait for each run and print a summary")
    parser.add_argument(
        "--schedule",
        action="store_true",
        help="create or update one nightly (03:00 UTC) schedule per scope and delete stale ones",
    )
    parser.add_argument("--tenant", help="only this tenant (default: every configured tenant)")
    parser.add_argument(
        "--confirm-gone",
        action="store_true",
        help=(
            "start runs that delete the index of a scope whose root is gone, "
            "without waiting for three nightly runs"
        ),
    )
    args = parser.parse_args()
    asyncio.run(run(args.wait, args.schedule, args.tenant, args.confirm_gone))


if __name__ == "__main__":
    main()
