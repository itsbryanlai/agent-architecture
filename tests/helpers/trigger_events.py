"""One tenant whose agent works when something happens in its list or form: the real pass and the real
steps of a run, over the in-memory stores, on a clock the test moves."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace

from temporalio.client import WorkflowExecutionStatus
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.config import Settings
from agentos.connectors.drive import DriveReader
from agentos.connectors.google_forms import FormAnswer, GoogleForm
from agentos.connectors.google_iam import FakeGoogleAccounts
from agentos.trigger_events import TriggerEvents
from agentos.trigger_runs import Ended, RunRef
from agentos.trigger_watches import LOOK_EVERY, InMemoryWatchStore
from tests.conftest import DB_ID, TENANT
from tests.helpers import triggers
from tests.helpers.agents import republish
from tests.helpers.trigger_runs import AGENT, OWNER, TRIGGER, TriggerWorld, says

ON = Settings(triggers="1", event_triggers="1")


def by_event(**over) -> dict:
    """Such a trigger as a published version holds it."""
    return triggers.by_event(id=TRIGGER, owner=OWNER, ask="Say what came in") | over


class Starts:
    """Temporal, as far as the pass uses it: one open workflow for each ID."""

    def __init__(self) -> None:
        self.refs: list[tuple] = []
        self.open: dict[str, str] = {}

    async def start_workflow(self, _run, *, args, id, **_options) -> None:
        if id in self.open:
            raise WorkflowAlreadyStartedError(id, "TriggerRunWorkflow")
        self.refs.append(tuple(args))
        self.open[id] = str(len(self.refs))

    def get_workflow_handle(self, workflow_id: str, *, run_id: str):
        async def describe():
            running = self.open.get(workflow_id) == run_id
            status = WorkflowExecutionStatus
            return SimpleNamespace(status=status.RUNNING if running else status.TIMED_OUT)

        return SimpleNamespace(describe=describe)


class EventWorld(TriggerWorld):
    def __init__(self, settings: Settings | None = None):
        super().__init__(settings or ON)
        self.temporal = Starts()
        self.watches = InMemoryWatchStore(self.store)
        self.events = TriggerEvents(self.runs, self.watches, self.temporal)
        self.google = FakeGoogleAccounts()
        self.google.add_form(GoogleForm(triggers.FORM, "Survey", {"q1": "Your <team>?"}))
        self.google.drive_clock = lambda: self.now
        self.google.add_drive_folder(triggers.FOLDER, "Team folder", drive_id="shared-drive-0001")
        runtime = self.registry.get(TENANT)
        drive = DriveReader(self.google, "agent@project.iam.gserviceaccount.com")
        self.registry.set(TENANT, replace(runtime, drive=drive))

    @classmethod
    async def publish(cls, *work: dict, settings: Settings | None = None, **over):
        return await super().publish(*(work or (by_event(),)), settings=settings, **over)

    async def change(self, **over) -> None:
        def apply(definition: dict) -> None:
            definition["triggers"] = [] if over.get("gone") else [by_event(**over)]

        await republish(self.agents, AGENT, apply)

    def item(self, title: str, by: str = "a-person", database: str = DB_ID) -> str:
        made = self.notion.add_page(
            database, {"Name": {"title": [{"text": {"content": title}}]}}, made_by=by
        )
        return made["id"].replace("-", "")

    def answer(self, answer_id: str, said: str, at: datetime | None = None) -> None:
        """Somebody sends an answer to the form, or sends it again."""
        _, answers = self.google.forms[triggers.FORM]
        answers[:] = [a for a in answers if a.id != answer_id]
        answers.append(FormAnswer(answer_id, at or self.now, "ana@acme.test", {"q1": (said,)}))

    async def look(self) -> None:
        """A pass, late enough for the next look."""
        self.later(seconds=LOOK_EVERY.total_seconds())
        await self.events.refresh()

    def started(self) -> int:
        return len(self.temporal.refs)

    def run_ref(self) -> RunRef:
        """The run that the last pass started."""
        workflow_id = ids.trigger_workflow_id(TENANT, AGENT, TRIGGER)
        run_key = ids.trigger_run_key(workflow_id, self.temporal.open[workflow_id])
        *where, schedule, what = self.temporal.refs[-1]
        return RunRef(*where, schedule, run_key, self.now, what)

    def close(self) -> None:
        """Its workflow is gone."""
        self.temporal.open.clear()

    async def read(self, ref: RunRef, ctx):
        return await ActivityEnvironment().run(self.runs.read_trigger_events, ref, ctx)

    async def thought(self, text: str = "Two came in."):
        """The run that was started, with its answer, not posted yet."""
        ref = self.run_ref()
        begun = await self.begin(ref)
        assert begun.ctx is not None, begun.reason
        await self.read(ref, begun.ctx)
        self.llm.queue(says(text))
        await self.think(ref, begun.ctx)
        return ref, begun.ctx

    async def run_to_the_end(self, text: str = "Two came in.") -> Ended:
        ref, ctx = await self.thought(text)
        ended = await self.post(ref, ctx)
        await self.finish(ref, ended)
        self.close()
        return ended

    def asked(self) -> str:
        """What the model was given first in its last call."""
        return self.llm.calls[-1]["messages"][0]["content"][0]["text"]

    def told(self) -> list[str]:
        return self.slack.in_(f"D-{OWNER}")

    async def limited(self, **settings) -> None:
        self.turn.settings = replace(self.turn.settings, **settings)
