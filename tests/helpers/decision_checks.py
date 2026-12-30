"""A draft that lists what a decision affects, and a check of it on decisions. Fakes only."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from agentos import ids
from agentos.config import TASK_QUEUE
from agentos.decision_checks import DecisionCase, DecisionRun, ExpectedPlace, score
from agentos.test_sets import run_definition_sha256
from agentos.workflows.decision_check import DecisionCheckWorkflow
from tests.conftest import ROOT_B, TENANT
from tests.helpers.agents import ADMIN, EDITOR, helper_block, make_published
from tests.helpers.decisions import CLEAR, NOT_CLEAR, reply_to
from tests.helpers.finding import AGENT, Finder, a_finder
from tests.helpers.knowledge import SCOPE_B, index

RUN_ID = ids.decision_check_id(TENANT, "check")
PAGE_URL = "https://console.test/ui/acme/agents/it-helper/versions/2#decisions"
MOVED = "The launch moves from 7 March to 14 March."
UNCLEAR = "We talked about the launch."


@dataclass
class Check:
    """A draft that reads one wiki more than the live version, and its decisions."""

    world: Finder
    version: int
    case_ids: list[str] = field(default_factory=list)
    is_read: bool = False

    async def read_sources(self) -> None:
        """Index everything as it is now, once."""
        if not self.is_read:
            self.is_read = True
            await self.world.index()
            await index(self.world, SCOPE_B, ROOT_B)

    async def add(self, decision: str, *expected: str) -> str:
        """A decision, with the documents it should find as keys such as ``notion:<id>``."""
        case_id = ids.decision_case_id(TENANT, str(len(self.case_ids) + 1))
        places = tuple(
            ExpectedPlace(*key.split(":"), url=f"https://x.test/{key}") for key in expected
        )
        case = DecisionCase(TENANT, AGENT, self.version, case_id, decision, places)
        await self.world.checks.add_case(TENANT, case)
        self.case_ids.append(case_id)
        return case_id

    async def run(self) -> DecisionRun:
        """The check, from its row to its end."""
        await self.read_sources()
        draft = await self.world.agents.get_version(TENANT, AGENT, self.version)
        sha256 = run_definition_sha256(draft.agent())
        run = DecisionRun(TENANT, RUN_ID, AGENT, self.version, ADMIN, sha256, tuple(self.case_ids))
        assert await self.world.checks.start_run(TENANT, run)
        await self.world.client.execute_workflow(
            DecisionCheckWorkflow.run,
            args=[TENANT, RUN_ID, PAGE_URL],
            id=RUN_ID,
            task_queue=TASK_QUEUE,
        )
        return await self.world.checks.get_run(TENANT, RUN_ID)

    async def shown(self, run: DecisionRun) -> list[tuple[str, int, int, tuple[str, ...]] | None]:
        """For each decision how it ended, how many places were found and missed, and the others."""
        found = []
        for case in await self.world.checks.cases(TENANT, AGENT, self.version):
            result = run.results.get(case.case_id)
            if result is None:
                found.append(None)
                continue
            scored = score(case.places, result)
            counts = len(scored.found), len(scored.missed), scored.also
            found.append((scored.verdict or result.code, *counts))
        return found


@asynccontextmanager
async def a_check(temporal, **more) -> AsyncIterator[Check]:
    async with a_finder(temporal, in_slack=True, **more) as world:

        def answers(call):
            vague = UNCLEAR in call["messages"][0]["content"][0]["text"]
            return reply_to(call, NOT_CLEAR if vague else CLEAR)

        world.llm.answers = answers
        await world.acts.members.add_member(TENANT, ADMIN, "admin", "U_ROOT")
        # The index holds it for another agent.
        hr_wiki = {"id": ROOT_B, "name": "HR wiki"}
        block = helper_block()
        block["grants"] = {"notion": {"pages": [hr_wiki]}}
        await make_published(world.agents, "hr-reader", block | {"actions": []})
        draft = await world.agents.create_draft(TENANT, AGENT, EDITOR)
        draft.definition["grants"]["notion"]["pages"].append(hr_wiki)
        await world.agents.replace_draft(TENANT, AGENT, draft.version, draft.definition)
        yield Check(world, draft.version)
