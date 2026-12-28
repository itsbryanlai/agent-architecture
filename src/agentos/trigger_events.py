"""Work that starts when something happens: the worker's pass over what the live triggers watch.

For each tenant, in turn: watch what the published versions say, give an end to runs whose
workflow is gone, drop what waited too long, look at the lists that are due, and start a run where
items wait and nothing refuses. A pass may stop at any point and another worker may make the
same one: a look has a lease (``trigger_watches``), a trigger has one workflow ID, and a run takes
its items under the tenant's lock (``trigger_store``).

* ``since`` is the publish from which every published version has the trigger with the same
  source. Notion shows whole minutes, so it is rounded down to one.
* What our own connection made, now or before, only counts as seen. So the agents never start
  each other.
* A look that may not read moves nothing, and one that fails is made again from the same time.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable
from datetime import UTC, datetime, timedelta

from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from agentos import ids
from agentos import trigger_store as store
from agentos.config import TASK_QUEUE, AgentVersion, event_triggers_on
from agentos.connectors.base import GrantDenied
from agentos.connectors.notion import NotionConnector
from agentos.proposals import find_trigger
from agentos.tenants import TenantDisabled, UnknownTenant
from agentos.trigger_runs import EVENT_SYSTEM, Ended, RunRef, TriggerRunActivities
from agentos.trigger_watches import Look, Seen, Watched, WatchStore
from agentos.triggers import BadTrigger, Trigger, parse_triggers
from agentos.workflows.trigger_run import TriggerRunWorkflow

log = logging.getLogger("agentos.trigger_events")

PASS_SECONDS = 30.0
# Each look goes back this far, for what Notion shows late.
LOOK_BACK = timedelta(minutes=10)
FAILURES_TO_TELL = 3
RUN_AT_MOST = timedelta(hours=3)
TENANTS_AT_ONCE = 10
LOOKS_AT_ONCE = 5
# A tenant's pass, a look, or what else is done for one trigger, in seconds.
TENANT_LIMIT = 240
LOOK_LIMIT = 60
TRIGGER_LIMIT = 30

Key = tuple[str, str]  # an agent and its trigger
Live = dict[Key, tuple[AgentVersion, Trigger]]


class TriggerEvents:
    def __init__(self, runs: TriggerRunActivities, watches: WatchStore, client: Client):
        self._runs = runs
        self._turn = runs.turn
        self._watches = watches
        self._client = client
        # Since when each trigger of an agent's live version watches: a version never changes.
        self._since: dict[tuple[str, str], tuple[int, dict[str, datetime]]] = {}
        self._watching: dict[str, bool] = {}
        # What was told already, so that Slack isn't asked again at every pass.
        self._told: set[tuple[str, ...]] = set()

    async def refresh(self) -> None:
        """One pass. What fails for a tenant, or for one of its triggers, is logged and holds up
        no other."""
        if not event_triggers_on(self._turn.settings):
            return
        places = asyncio.Semaphore(TENANTS_AT_ONCE)

        async def one(tenant_id: str) -> None:
            async with places:
                await self._try(self._tenant(tenant_id), TENANT_LIMIT, tenant_id)

        await asyncio.gather(*(one(t) for t in self._turn.registry.tenants()))

    async def _try(self, step: Awaitable[None], seconds: float, tenant_id: str, *key: str) -> None:
        try:
            async with asyncio.timeout(seconds):
                await step
        except Exception as err:  # noqa: BLE001 - the next pass tries again
            log.error(
                "work by event failed tenant_id=%s key=%s error_type=%s",
                tenant_id,
                ":".join(key),
                type(err).__name__,
            )

    async def _tenant(self, tenant_id: str) -> None:
        live = {
            (agent_id, trigger.trigger_id): (agent, trigger)
            for agent_id, agent in (await self._turn.agents.published_all(tenant_id)).items()
            for trigger in agent.triggers
            if trigger.when is not None
        }
        if live or self._watching.get(tenant_id, True):
            await self._watches.keep(
                tenant_id, [await self._watched(tenant_id, *w) for w in live.values()]
            )
            self._watching[tenant_id] = bool(live)
        for run in await self._turn.triggers.left_open(tenant_id, self._turn.clock()):
            await self._try(self._end_if_gone(run), TRIGGER_LIMIT, tenant_id, run.run_key)
        if not live:
            return
        overdue = await self._watches.overdue(tenant_id, self._turn.clock())
        for key, count in overdue.items():
            if key in live:
                await self._try(
                    self._expire(tenant_id, *live[key], count), TRIGGER_LIMIT, tenant_id, *key
                )
        await self._look_at_all(tenant_id)
        waiting = await self._watches.waiting(tenant_id, self._turn.clock())
        await asyncio.gather(
            *(
                self._try(self._start(tenant_id, *live[key]), TRIGGER_LIMIT, tenant_id, *key)
                for key in waiting
                if key in live
            )
        )

    # --- what is watched -----------------------------------------------------------------

    async def _watched(self, tenant_id: str, agent: AgentVersion, trigger: Trigger) -> Watched:
        known = self._since.get((tenant_id, agent.agent_id))
        if known is None or known[0] != agent.version:
            known = agent.version, await self._first_live(tenant_id, agent)
            self._since[(tenant_id, agent.agent_id)] = known
        since = known[1][trigger.trigger_id]
        return Watched(agent.agent_id, trigger.trigger_id, trigger.starts.sha256, since)

    async def _first_live(self, tenant_id: str, agent: AgentVersion) -> dict[str, datetime]:
        """When each trigger of the live version was first published with what starts it now,
        without a published version in between that did not have it so."""
        going = {t.trigger_id: t.starts for t in agent.triggers if t.when is not None}
        first: dict[str, datetime] = {}
        for version in await self._turn.agents.versions(tenant_id, agent.agent_id):
            at = version.published_at
            if version.version > agent.version or at is None or not going:
                continue
            try:
                had = parse_triggers(version.definition.get("triggers"), strict=False)
            except BadTrigger:
                break
            starts = {t.trigger_id: t.starts for t in had}
            going = {t: what for t, what in going.items() if starts.get(t) == what}
            first |= dict.fromkeys(going, at.replace(second=0, microsecond=0))
        return first

    # --- looking -------------------------------------------------------------------------

    async def _look_at_all(self, tenant_id: str) -> None:
        """Every look that is due, a few at a time, for as long as one may take."""
        started = asyncio.get_running_loop().time()
        while asyncio.get_running_loop().time() - started < LOOK_LIMIT:
            held = []
            while len(held) < LOOKS_AT_ONCE:
                look = await self._watches.take(tenant_id, self._turn.clock())
                if look is None:
                    break
                held.append(look)
            if not held:
                return
            await asyncio.gather(
                *(
                    self._try(
                        self._look(look),
                        LOOK_LIMIT + TRIGGER_LIMIT,
                        tenant_id,
                        look.agent_id,
                        look.trigger_id,
                    )
                    for look in held
                )
            )

    async def _look(self, look: Look) -> None:
        now = self._turn.clock()
        agent = await self._turn.agents.published(look.tenant_id, look.agent_id)
        trigger = find_trigger(agent, look.trigger_id)
        if (
            agent is None
            or trigger is None
            or trigger.when is None
            or trigger.when.sha256 != look.what_sha256
        ):
            await self._watches.put_off(look, now)
            return
        try:
            async with asyncio.timeout(LOOK_LIMIT):
                runtime = self._turn.registry.get(look.tenant_id)
                reader = await self._turn.reader(look.tenant_id, agent, EVENT_SYSTEM)
                if not isinstance(reader, NotionConnector):
                    await self._watches.put_off(look, now)
                    return
                # What is older than this would be dropped, and reading it all could take too long.
                since = max(look.cursor - LOOK_BACK, now - store.EVENTS_WAIT)
                with reader.bulk_priority():
                    found = await reader.new_items(trigger.when.source, since)
                if self._turn.registry.get(look.tenant_id).notion_api is not runtime.notion_api:
                    # Who made an item was compared with a connection that is gone.
                    raise ConnectionError("the connection changed during the look")
        except (GrantDenied, TenantDisabled, UnknownTenant):
            await self._watches.put_off(look, now)
            return
        except Exception as err:  # noqa: BLE001 - counted, and tried again from the same time
            log.warning(
                "look failed tenant_id=%s agent_id=%s trigger_id=%s error_type=%s",
                look.tenant_id,
                look.agent_id,
                look.trigger_id,
                type(err).__name__,
            )
            await self._turn.note_read_error(look.tenant_id, EVENT_SYSTEM, err)
            if await self._watches.look_failed(look, now) >= FAILURES_TO_TELL:
                await self._tell_of_failing(look, agent, trigger, now)
            return
        ours = look.own_ids | {found.own_id}
        seen = [
            Seen(i.item_id, i.made_at >= look.since and i.made_by not in ours) for i in found.items
        ]
        await self._watches.looked(look, seen, found.own_id, now)

    async def _tell_of_failing(
        self, look: Look, agent: AgentVersion, trigger: Trigger, now: datetime
    ) -> None:
        since = look.cursor.astimezone(UTC).isoformat()
        words = (
            f"can't start now: the list could not be read {FAILURES_TO_TELL} times in a row. It "
            "keeps trying, and what comes in meanwhile is not lost. If this goes on, ask an admin "
            "to check the Notion connection and that the list is still shared with it."
        )
        await self._notify(look.tenant_id, agent, trigger, "looks", since, words, now)

    async def _notify(
        self,
        tenant_id: str,
        agent: AgentVersion,
        trigger: Trigger,
        what: str,
        since: str,
        words: str,
        now: datetime,
    ) -> None:
        told = (tenant_id, trigger.trigger_id, what, since)
        if told in self._told:
            return
        people = [trigger.owner]
        await self._runs.notify(tenant_id, agent, trigger, people, what, since, words, now)
        self._told.add(told)

    # --- what waits ----------------------------------------------------------------------

    async def _expire(
        self, tenant_id: str, agent: AgentVersion, trigger: Trigger, count: int
    ) -> None:
        """Tell the owner, at most once a day, then drop what waited too long."""
        now = self._turn.clock()
        items = "1 new item" if count == 1 else f"{count} new items"
        words = (
            f"left out {items}: nothing could start for {store.EVENTS_WAIT.days} days. See why on "
            "the agent's page."
        )
        day = now.astimezone(UTC).date().isoformat()
        await self._notify(tenant_id, agent, trigger, "expired", day, words, now)
        await self._watches.expire(tenant_id, agent.agent_id, trigger.trigger_id, now)

    async def _start(self, tenant_id: str, agent: AgentVersion, trigger: Trigger) -> None:
        now = self._turn.clock()
        what = trigger.starts.sha256
        where = (tenant_id, agent.agent_id, trigger.trigger_id)
        reason = await self._runs.event_refusal(RunRef(*where, "", "", now, what))
        if reason:
            await self._say_why(tenant_id, agent, trigger, reason, now)
            return
        try:
            await self._client.start_workflow(
                TriggerRunWorkflow.run,
                args=[*where, "", what],
                id=ids.trigger_workflow_id(*where),
                task_queue=TASK_QUEUE,
                id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE,
                id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
                execution_timeout=RUN_AT_MOST,
            )
        except WorkflowAlreadyStartedError:
            pass  # a run is under way; what waits is for the next one

    async def _say_why(
        self, tenant_id: str, agent: AgentVersion, trigger: Trigger, reason: str, now: datetime
    ) -> None:
        """Pause the work and tell of it where a run that ends so does (``finish_trigger_run``)."""
        where = (tenant_id, agent.agent_id, trigger.trigger_id)
        if reason in (store.OWNER_GONE, store.PLACE):
            await self._turn.triggers.pause(*where, reason, now)
        elif reason == store.PAUSED:
            state = await self._turn.triggers.state(*where)
            reason = state.paused_reason or ""
        elif reason not in (store.DAY_LIMIT, store.TRIGGER_LIMIT, store.TENANT_LIMIT):
            return
        if reason == store.BY_PERSON:
            return
        paused_at = (await self._turn.triggers.state(*where)).paused_at
        told = (*where, reason, f"{now.astimezone(UTC):%Y-%m}", str(paused_at))
        if told not in self._told:
            await self._runs.tell_of_stop(tenant_id, agent, trigger, reason, now)
            self._told.add(told)

    async def _end_if_gone(self, run: store.TriggerRun) -> None:
        """End a run whose workflow closed, or can't be found, without ending it."""
        workflow_id, _, run_id = run.run_key.rpartition(":")
        try:
            handle = self._client.get_workflow_handle(workflow_id, run_id=run_id)
            if (await handle.describe()).status is WorkflowExecutionStatus.RUNNING:
                return
        except RPCError as err:
            if err.status is not RPCStatusCode.NOT_FOUND:
                raise
        ref = RunRef(run.tenant_id, run.agent_id, run.trigger_id, "", run.run_key, run.started_at)
        what = await self._runs.finish_trigger_run(ref, Ended(store.FAILED, store.ERROR))
        if what:
            await self._runs.tell_about_trigger(ref, what)
