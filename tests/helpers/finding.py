"""An agent that reads a Notion tree, a Notion list and a Drive folder, all of it indexed, and a
workflow that looks for what a decision affects there. Fakes only."""

import json
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

import httpx
from notion_client.errors import APIResponseError
from temporalio.worker import Worker

from agentos import ids
from agentos import rollout_store as rows
from agentos.activities import AgentActivities
from agentos.agent_store import seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.budgets import BudgetGuard, InMemoryBudgetStore
from agentos.config import TASK_QUEUE, Settings, parse_agents_config
from agentos.connectors.drive import DriveReader
from agentos.connectors.google_iam import DriveSection
from agentos.connectors.notion import text_block
from agentos.content_store import InMemoryContentStore
from agentos.decision_check_activities import DecisionCheckActivities
from agentos.decision_checks import InMemoryDecisionCheckStore
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.finding import Change, Coverage, Decision
from agentos.knowledge.drive_indexing import DriveIndexActivities
from agentos.knowledge.embedder import FakeEmbedder
from agentos.knowledge.indexing import IndexActivities
from agentos.knowledge.reads import DONE, InMemoryKnowledgeReadStore, KnowledgeRead
from agentos.knowledge.store import InMemoryKnowledgeStore
from agentos.llm import ScriptedLLMClient
from agentos.models import LLMResponse, Usage
from agentos.rollout_activities import FindRef
from agentos.rollout_store import InMemoryRolloutStore, Rollout
from agentos.slack_client import FakeSlack
from agentos.stores import (
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.switches import InMemorySwitchStore
from agentos.tenants import TenantRegistry, runtime_for
from agentos.usage import InMemoryUsageStore, Prices, UsageRecorder
from agentos.workflows.conversation import ConversationWorkflow
from agentos.workflows.decision_check import DecisionCheckWorkflow
from agentos.workflows.drive_indexing import DriveIndexingWorkflow
from agentos.workflows.indexing import IndexingWorkflow
from agentos.workflows.rollout import RolloutWorkflow
from tests.conftest import (
    ALICE,
    BOB,
    DB_ID,
    PAGE_A1,
    PAGE_A2,
    PAGE_B1,
    ROOT_A,
    ROOT_B,
    TENANT,
    make_fake_notion,
    title_prop,
)
from tests.helpers.budgets import usage_row
from tests.helpers.drive import (
    DRIVE_DOC,
    DRIVE_SCOPE,
    DRIVE_SHEET,
    drive_account_email,
    drive_agents_dict,
    make_drive_google,
    run_drive_index,
)
from tests.helpers.finding_workflow import FindInTest
from tests.helpers.knowledge import SCOPE_A, index, plain
from tests.helpers.usage import price

AGENT = "it-helper"
RUN = ids.rollout_id(TENANT, "1")
DECISION = Decision(
    "The launch moves from 7 March to 14 March.",
    (Change("the launch", "7 March", "14 March", "2027-03-07"),),
)
OLD_SPELLINGS = ("7 March", "March 7", "2027-03-07")
# What a call costs in the prices of these tests: a fifth of a cent.
A_CALL = Usage(input_tokens=1000, model="m")
_PASSAGE = re.compile(r'<passage n="(\d+)"([^>]*)>(.*?)</passage>', re.DOTALL)


def paragraph(text: str) -> dict:
    return text_block("paragraph", text)


def notion_error(code: str, status: int, wait: int | None = None) -> APIResponseError:
    headers = httpx.Headers({} if wait is None else {"retry-after": str(wait)})
    return APIResponseError(code, status, "no", headers, "", None, None)


def reply(*answers: dict, usage: Usage = A_CALL, stop: str = "end_turn") -> LLMResponse:
    return LLMResponse(json.dumps({"answers": list(answers)}), [], stop, usage=usage)


def shown(call: dict) -> list[tuple[int, list[int], str]]:
    """The passages of one call: number, the changes asked about, text."""
    data = call["messages"][0]["content"][0]["text"]
    found = []
    for number, attributes, text in _PASSAGE.findall(data):
        asked = re.search(r'check="([\d,]+)"', attributes)
        changes = [int(n) for n in asked[1].split(",")] if asked else []
        found.append((int(number), changes, text))
    return found


def a_careful_reader(call: dict) -> LLMResponse:
    """Says "change" for every passage it is asked about, and "leave" in minutes."""
    data = call["messages"][0]["content"][0]["text"]
    answers = []
    for number, changes, text in shown(call):
        for change in changes:
            answer = {"passage": number, "change": change, "verdict": "leave"}
            if '<document title="Minutes' not in data:
                old = next(words for words in OLD_SPELLINGS if words in text)
                answer |= {"verdict": "change", "old": old, "new": "14 March"}
            answers.append(answer)
    return reply(*answers)


@dataclass
class Finder:
    """The world of one search, and what a test reads back."""

    client: object
    acts: AgentActivities
    notion: object
    google: object
    llm: ScriptedLLMClient
    slack: FakeSlack
    agents: object
    store: InMemoryRolloutStore
    usage: InMemoryUsageStore
    budgets: InMemoryBudgetStore
    switches: InMemorySwitchStore
    reads: InMemoryKnowledgeReadStore
    steps: DecisionCheckActivities | None = None
    checks: InMemoryDecisionCheckStore = field(default_factory=InMemoryDecisionCheckStore)
    clock_step: float = 0.0  # how long each look at the clock takes
    now: float = field(default=0.0)

    def monotonic(self) -> float:
        self.now += self.clock_step
        return self.now

    async def index(self) -> None:
        await self.reading(SCOPE_A, "notion")
        await self.reading(DRIVE_SCOPE, "drive")
        await index(self, SCOPE_A, ROOT_A)
        await run_drive_index(self)

    async def reading(self, scope: str, connector: str, state: str = DONE) -> None:
        now = datetime.now(UTC)
        await self.reads.put(KnowledgeRead(TENANT, scope, connector, state, now))

    async def start(self, decision: Decision = DECISION) -> FindRef:
        now = datetime.now(UTC)
        run = Rollout(TENANT, RUN, AGENT, now, now, state=rows.FINDING, decision=decision)
        await self.store.open(run)
        return FindRef(TENANT, RUN)

    async def find(self, decision: Decision = DECISION, limit_seconds: float = 1800):
        """Run the search to its end."""
        ref = await self.start(decision)
        return await self.client.execute_workflow(
            FindInTest.run, args=[ref, limit_seconds], id=f"wf-{RUN}", task_queue=TASK_QUEUE
        )

    def audited(self) -> list[tuple[str, str, dict]]:
        """What the audit log says was read: the tool, how it ended, the counts and IDs."""
        return [(e.tool, e.outcome, e.read) for e in self.acts.audit.events]

    async def places(self) -> set[tuple[str, str, str]]:
        """Each place to show: the document, the verdict, the words that are wrong."""
        return {
            (p.page_id, str(p.verdict), p.old)
            for p in await self.store.places(TENANT, RUN)
            if p.verdict != "leave"
        }

    async def coverage(self) -> Coverage:
        return (await self.store.get(TENANT, RUN)).coverage

    def add_item(self, title: str, *text: str, by: str = "a-person") -> str:
        """A row of the list with text in it. Returns its ID as the finder writes it."""
        page = self.notion.add_page(DB_ID, {"Name": title_prop(title)}, made_by=by)
        self.notion.set_blocks(page["id"], [paragraph(line) for line in text])
        return plain(page["id"])


def the_wiki() -> dict:
    return {
        "title": "IT wiki",
        "blocks": [paragraph("How we work.")],
        "children": [
            {
                "id": PAGE_A1,
                "title": "Launch plan",
                "blocks": [paragraph("The launch is on 7 March."), paragraph("Press: 17 March.")],
            },
            {
                "id": PAGE_A2,
                "title": "Minutes of 2 February",
                "blocks": [paragraph("We said: the launch is on 7 March.")],
            },
        ],
    }


@asynccontextmanager
async def a_finder(
    temporal,
    grants: dict | None = None,
    content: InMemoryContentStore | None = None,
    store: InMemoryRolloutStore | None = None,
    audit: InMemoryAuditStore | None = None,
    in_slack: bool = False,
    checks: InMemoryDecisionCheckStore | None = None,
) -> AsyncIterator[Finder]:
    """``it-helper`` with a wiki, the list and a Drive folder; ``grants`` replaces those of
    Notion by name. Nothing is indexed before ``index``. ``in_slack``: people talk with it in
    Slack, and it may list what a decision affects."""
    raw = drive_agents_dict()
    if in_slack:
        raw["agents"][AGENT]["actions"] = ["search_items", "find_affected_places"]
        content = content or InMemoryContentStore()
    notion_grants = raw["agents"][AGENT]["grants"]["notion"]
    notion_grants["pages"] = [{"id": ROOT_A, "name": "IT wiki"}]
    notion_grants.update(grants or {})
    cfg = parse_agents_config(raw)
    notion, google = make_fake_notion(), make_drive_google()
    notion.add_page_tree(ROOT_A, the_wiki())
    outside = {"id": PAGE_B1, "title": "Plan", "blocks": [paragraph("The launch is on 7 March.")]}
    notion.add_page_tree(ROOT_B, {"title": "HR wiki", "children": [outside]})
    slack = FakeSlack(emails={ALICE: "alice@example.com", BOB: "bob@example.com"})
    email = drive_account_email(google)
    connections = InMemoryDriveConnectionStore()
    await connections.connect(TENANT, email, datetime.now(UTC))
    registry = TenantRegistry(
        {TENANT: runtime_for(cfg, slack, notion, drive=DriveReader(google, email))}
    )
    knowledge, embedder, agents = InMemoryKnowledgeStore(), FakeEmbedder(), seeded_agent_store(cfg)
    usage, budgets, switches = InMemoryUsageStore(), InMemoryBudgetStore(), InMemorySwitchStore()
    reads, llm = InMemoryKnowledgeReadStore(), ScriptedLLMClient()
    llm.answers = a_careful_reader
    prices = Prices([price("m"), price(embedder.model, i="0")])
    guard = BudgetGuard(budgets, usage, ttl_seconds=0)
    acts = AgentActivities(
        settings=Settings(decisions="1" if in_slack else None),
        registry=registry,
        history=InMemoryHistoryStore(),
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        llm=llm,
        tool_outputs=InMemoryToolOutputStore(),
        audit=audit or InMemoryAuditStore(),
        agents=agents,
        knowledge=knowledge,
        embedder=embedder,
        usage=UsageRecorder(usage, prices),
        budgets=guard,
        switches=switches,
        content=content,
        google=google,
        drive_connections=connections,
    )
    shared = {"switches": switches, "budgets": guard, "reads": reads}
    finder = Finder(
        temporal.client,
        acts,
        notion,
        google,
        llm,
        slack,
        agents,
        store or InMemoryRolloutStore(),
        usage,
        budgets,
        switches,
        reads,
    )
    acts.visibility_interval = 0
    finder.checks = checks or finder.checks
    steps = DecisionCheckActivities(
        acts, finder.store, reads, finder.checks, monotonic=finder.monotonic
    )
    finder.steps = steps
    talk = [ConversationWorkflow, RolloutWorkflow, DecisionCheckWorkflow] if in_slack else []
    worker = Worker(
        temporal.client,
        task_queue=temporal.task_queue,
        workflows=[FindInTest, IndexingWorkflow, DriveIndexingWorkflow, *talk],
        activities=[
            *steps.all(),
            *(acts.all() if in_slack else []),
            *IndexActivities(registry, knowledge, embedder, agents, **shared).all(),
            *DriveIndexActivities(
                registry, knowledge, embedder, agents, google, connections, **shared
            ).all(),
        ],
        interceptors=[temporal.children],
    )
    async with worker:
        yield finder


def add_launch_files(finder: Finder) -> None:
    """A Doc and a Sheet that name the old date, each written its own way."""
    finder.google.set_drive_content(
        DRIVE_DOC, [DriveSection("Dates", "We launch on March 7.\nPress follows on March 17.")]
    )
    finder.google.set_drive_content(
        DRIVE_SHEET, [DriveSection("Q1", "Task,Date\nLaunch,2027-03-07\nPress,2027-03-17\n")]
    )


async def spend_the_budget(finder):
    await finder.budgets.set_budget(TENANT, AGENT, Decimal(1), "U_ADMIN")
    await finder.usage.record(usage_row("k", AGENT, "2", at=datetime.now(UTC)))


class LosesAnswers:
    """The answer to the first call of each named method is lost after the method did its work."""

    LOST: tuple[str, ...] = ()

    def __getattribute__(self, name):
        method = super().__getattribute__(name)
        if name not in type(self).LOST:
            return method

        async def call(*args, **kwargs):
            answer = await method(*args, **kwargs)
            lost = self.__dict__.setdefault("lost", set())
            if name not in lost:
                lost.add(name)
                raise ConnectionError("the connection was lost")
            return answer

        return call
