"""One tenant whose agent works by itself, on a clock the test moves: the real activities and the
real once-only post, over the in-memory stores and a Slack that takes the messages."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

from temporalio.testing import ActivityEnvironment
from temporalio.worker import Worker

from agentos import ids
from agentos.activities import AgentActivities
from agentos.agent_store import InMemoryAgentStore
from agentos.audit import InMemoryAuditStore
from agentos.config import TASK_QUEUE, Settings, parse_agents_config
from agentos.connectors.notion import Hang
from agentos.llm import LLMResponse, ScriptedLLMClient, ToolCall
from agentos.members import InMemoryMemberStore
from agentos.models import Usage
from agentos.slack_client import RealSlackPoster
from agentos.stores import (
    InMemoryExternalWriteStore,
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.tenants import TenantRegistry, runtime_for
from agentos.tool_names import STAY_SILENT_TOOL
from agentos.trigger_runs import RunRef, TriggerRunActivities
from agentos.trigger_store import InMemoryTriggerStore, TriggerRun
from agentos.triggers import parse_triggers
from agentos.usage import InMemoryUsageStore, UsageRecorder
from agentos.workflows.trigger_run import TriggerRunWorkflow
from tests.conftest import TEAM, TENANT, agents_dict, make_fake_notion
from tests.helpers.agents import make_published, republish
from tests.helpers.findings import WebAPI
from tests.helpers.test_runs import PRICE_MODEL, run_prices
from tests.helpers.triggers import MONDAY, block

OWNER, ADMIN = "U_ANA", "U_ADMIN"
AGENT, TRIGGER = "it-helper", "tr-0000000a"
AT_NINE = datetime(2026, 12, 21, 1, 0, tzinfo=UTC)  # Monday 09:00 in Singapore
CONSOLE = "https://console.example"


def stored(**over) -> dict:
    """A trigger as a published version holds it."""
    return {
        "id": TRIGGER,
        "owner": OWNER,
        "schedule": dict(MONDAY),
        "ask": "Summarise open requests",
        "post_to": "C_IT",
    } | over


def says(text: str | None, stop: str = "end_turn") -> LLMResponse:
    return LLMResponse(text=text, tool_calls=[], stop_reason=stop, usage=_USAGE)


def calls(name: str, stop: str = "tool_use", **given) -> LLMResponse:
    return LLMResponse(
        text=None, tool_calls=[ToolCall("t1", name, given)], stop_reason=stop, usage=_USAGE
    )


def silent() -> LLMResponse:
    return calls(STAY_SILENT_TOOL)


_USAGE = Usage(1000, 100, model=PRICE_MODEL)


class TriggerSlack(WebAPI):
    """``people`` are Slack's flags and names by user ID; anyone else is a full member."""

    def __init__(self, clock):
        super().__init__(clock)
        self.people: dict[str, dict] = {OWNER: {"profile": {"display_name": "Ana"}}}
        self.lookups_refused: str | None = None
        self._hang: Hang | None = None

    async def users_info(self, user: str) -> dict:
        if self.lookups_refused:
            raise ConnectionError(self.lookups_refused)
        return {"user": {"id": user, "team_id": TEAM, **self.people.get(user, {})}}

    def hang_after_post(self) -> Hang:
        """The next post arrives, and its answer only once the ``Hang`` is released."""
        self._hang = Hang()
        return self._hang

    async def chat_postMessage(self, **message) -> dict:
        sent = await super().chat_postMessage(**message)
        if self._hang is not None:
            hang, self._hang = self._hang, None
            await hang.wait()
        return sent

    def in_(self, channel: str) -> list[str]:
        return [p["text"] for p in self.posts if p["channel"] == channel]


class LosingUsage(InMemoryUsageStore):
    """``lose`` rows are not stored, as in an outage of the database."""

    lose = False

    async def record(self, event) -> None:
        if self.lose:
            raise ConnectionError("the row was not stored")
        await super().record(event)


class TriggerWorld:
    def __init__(self, settings: Settings | None = None):
        self.now = AT_NINE
        config = parse_agents_config(agents_dict() | {"admins": [ADMIN], "channels": {}})
        self.slack = TriggerSlack(lambda: self.now)
        poster = RealSlackPoster("fake")
        poster._client = poster._lookup_client = self.slack
        self.notion = make_fake_notion()
        self.notion.clock = lambda: self.now
        self.registry = TenantRegistry({TENANT: runtime_for(config, poster, self.notion)})
        self.llm, self.agents = ScriptedLLMClient(), InMemoryAgentStore(clock=lambda: self.now)
        self.usage = LosingUsage()
        self.writes = InMemoryExternalWriteStore(clock=lambda: self.now)
        self.store = InMemoryTriggerStore(self.usage, self.writes)

        async def no_wait(_seconds: float) -> None:
            return None

        self.turn = AgentActivities(
            settings=settings or Settings(triggers="1"),
            registry=self.registry,
            history=InMemoryHistoryStore(),
            idem=InMemoryIdempotencyStore(),
            links=InMemoryTaskLinkStore(),
            llm=self.llm,
            tool_outputs=InMemoryToolOutputStore(),
            audit=InMemoryAuditStore(),
            agents=self.agents,
            members=InMemoryMemberStore(),
            external_writes=self.writes,
            usage=UsageRecorder(self.usage, run_prices(), clock=lambda: self.now, sleep=no_wait),
            triggers=self.store,
        )
        self.turn.clock, self.turn.visibility_interval = lambda: self.now, 0
        self.runs = TriggerRunActivities(self.turn, CONSOLE)

    @classmethod
    async def publish(cls, *triggers: dict, settings: Settings | None = None, **over):
        world = cls(settings)
        over = {"actions": ["search_items", "my_items", "create_item"]} | over
        await make_published(world.agents, definition=block(*(triggers or (stored(),)), **over))
        return world

    async def change(self, **over) -> None:
        """Publish a version whose trigger differs in ``over``, or that has none (``gone``)."""

        def apply(definition: dict) -> None:
            definition["triggers"] = [] if over.get("gone") else [stored(**over)]

        await republish(self.agents, AGENT, apply)

    def later(self, **time) -> None:
        self.now += timedelta(**time)

    def ref(self, key: str = "1", **over) -> RunRef:
        (trigger,) = parse_triggers([stored(**over)])
        workflow_id = ids.trigger_workflow_id(TENANT, AGENT, TRIGGER)
        run_key = ids.trigger_run_key(workflow_id, key)
        return RunRef(TENANT, AGENT, TRIGGER, trigger.schedule.sha256, run_key, self.now)

    # --- the steps of a run, by hand -------------------------------------------------------

    async def begin(self, ref: RunRef):
        return await ActivityEnvironment().run(self.runs.begin_trigger_run, ref)

    async def think(self, ref: RunRef, ctx, key: str = "s0"):
        return await ActivityEnvironment().run(self.turn.call_model, ctx, ref.run_key, key)

    async def answered(self, ref: RunRef, text: str = "Two are open."):
        """A run that has its answer and has not posted it: what ``post`` takes."""
        begun = await self.begin(ref)
        self.llm.queue(says(text))
        await self.think(ref, begun.ctx)
        return ref, begun.ctx

    async def post(self, ref: RunRef, ctx, citations=()):
        return await ActivityEnvironment().run(
            self.runs.post_trigger_answer, ref, ctx, "s0", list(citations), False
        )

    async def finish(self, ref: RunRef, ended) -> str:
        """End the run and tell whoever is to be told, twice, as a retry does."""
        env = ActivityEnvironment()
        for _ in range(2):
            what = await env.run(self.runs.finish_trigger_run, ref, ended)
            if what:
                await env.run(self.runs.tell_about_trigger, ref, what)
        return what

    async def last(self) -> TriggerRun:
        return (await self.store.runs(TENANT, AGENT, [TRIGGER], 1))[TRIGGER][0]

    async def paused(self) -> str | None:
        return (await self.store.state(TENANT, AGENT, TRIGGER)).paused_reason

    # --- the workflow ----------------------------------------------------------------------

    def worker(self, scope) -> Worker:
        return Worker(
            scope.client,
            task_queue=scope.task_queue,
            workflows=[TriggerRunWorkflow],
            activities=self.turn.all() + self.runs.all(),
            max_cached_workflows=0,  # so that another worker can go on with a run at once
        )

    @asynccontextmanager
    async def working(self, scope):
        async with self.worker(scope):
            yield

    async def start(self, scope, number: int = 1):
        self.now = await scope.server.get_current_time()
        (trigger,) = parse_triggers([stored()])
        return await scope.client.start_workflow(
            TriggerRunWorkflow.run,
            args=[TENANT, AGENT, TRIGGER, trigger.schedule.sha256],
            id=f"{ids.trigger_workflow_id(TENANT, AGENT, TRIGGER)}-{number}",
            task_queue=TASK_QUEUE,
        )


async def both(*steps):
    return await asyncio.gather(*steps, return_exceptions=True)
