"""Shared fixtures. Everything here is a fake: no test talks to Claude, Slack
or Notion. Workflow tests use Temporal's time-skipping test server."""

from __future__ import annotations

import asyncio
import copy
from dataclasses import dataclass, field

import pytest
import pytest_asyncio
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from agentos.activities import AgentActivities
from agentos.agent_store import InMemoryAgentStore, seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.budgets import BudgetGuard, InMemoryBudgetStore
from agentos.config import (
    AgentsConfig,
    Settings,
    TenantsConfig,
    parse_agents_config,
)
from agentos.connector_health import ConnectorHealthChecker, InMemoryConnectorHealthStore
from agentos.connectors.drive import DriveReader
from agentos.connectors.notion import FakeNotionAPI, text_block
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.knowledge.drive_indexing import DriveIndexActivities
from agentos.knowledge.embedder import FakeEmbedder
from agentos.knowledge.indexing import IndexActivities
from agentos.knowledge.reads import InMemoryKnowledgeReadStore
from agentos.knowledge.store import InMemoryKnowledgeStore
from agentos.llm import ScriptedLLMClient
from agentos.members import InMemoryMemberStore
from agentos.slack_client import FakeSlack
from agentos.stores import (
    InMemoryExternalWriteStore,
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.switches import InMemorySwitchStore
from agentos.tenants import TenantRegistry, runtime_for
from agentos.trigger_runs import TriggerRunActivities
from agentos.usage import InMemoryUsageStore
from agentos.workflows.conversation import ConversationWorkflow
from agentos.workflows.drive_indexing import DriveIndexingWorkflow
from agentos.workflows.indexing import IndexingWorkflow
from agentos.workflows.page_refresh import PageRefreshWorkflow
from agentos.workflows.task import TaskWorkflow
from agentos.workflows.trigger_run import TriggerRunWorkflow
from tests.helpers.temporal import (
    TemporalScope,
    current_server,
    replace_server_if_stuck,
    set_server,
)

TENANT = "acme"
TEAM = "T0TEST"
DB_ID = "11111111-2222-3333-4444-555555555555"
OTHER_DB_ID = "99999999-8888-7777-6666-555555555555"
ALICE = "U_ALICE"
BOB = "U_BOB"
ALICE_NOTION = "notion-user-alice"
BOB_NOTION = "notion-user-bob"
PROPERTY_IDS = {
    "title": "title",
    "status": "stat1",
    "requested_by": "reqby1",
    "request_id": "reqid1",
}


def default_schema() -> dict:
    """The schema of the shared test database, matching the grant's names."""
    return {
        "Name": {"id": "title", "type": "title"},
        "Status": {"id": "stat1", "type": "status", "options": ["To do", "Done"]},
        "Requested by": {"id": "reqby1", "type": "people"},
        "Agent request ID": {"id": "reqid1", "type": "rich_text"},
    }


def agents_dict() -> dict:
    return {
        "tenant_id": TENANT,
        "slack_team_id": TEAM,
        "agents": {
            "it-helper": {
                "version": 1,
                "name": "IT helper",
                "system_prompt": "You help employees with IT requests.",
                "max_steps": 6,
                "grants": {
                    "notion": {
                        "databases": [
                            {
                                "id": DB_ID,
                                "name": "IT requests",
                                "properties": {
                                    "title": "Name",
                                    "status": "Status",
                                    "done_values": ["Done"],
                                    "requested_by": "Requested by",
                                    "request_id": "Agent request ID",
                                },
                                "property_ids": dict(PROPERTY_IDS),
                            }
                        ]
                    }
                },
                "follow_up": {
                    "poll_interval_minutes": 15,
                    "stale_after_days": 3,
                    "max_watch_days": 30,
                },
                "approval": {"expires_after_hours": 72, "reminder_after_hours": 24},
            }
        },
        "default_agent": "it-helper",
    }


@pytest.fixture
def agents() -> AgentsConfig:
    return parse_agents_config(agents_dict())


def make_fake_notion() -> FakeNotionAPI:
    api = FakeNotionAPI(
        users=[
            {
                "object": "user",
                "id": ALICE_NOTION,
                "name": "Alice",
                "type": "person",
                "person": {"email": "Alice@Example.com"},
            },
            {
                "object": "user",
                "id": BOB_NOTION,
                "name": "Bob",
                "type": "person",
                "person": {"email": "bob@example.com"},
            },
            {"object": "user", "id": "bot-1", "name": "notion-bot", "type": "bot", "bot": {}},
        ]
    )
    api.add_database(DB_ID)
    api.add_database(OTHER_DB_ID)
    api.set_schema(DB_ID, default_schema())
    return api


def title_prop(title: str) -> dict:
    return {"title": [{"text": {"content": title}}]}


@dataclass
class Harness:
    wf_env: TemporalScope
    agents: AgentsConfig
    llm: ScriptedLLMClient
    slack: FakeSlack
    notion: FakeNotionAPI
    history: InMemoryHistoryStore
    idem: InMemoryIdempotencyStore
    links: InMemoryTaskLinkStore
    tool_outputs: InMemoryToolOutputStore
    audit: InMemoryAuditStore = field(default_factory=InMemoryAuditStore)
    agent_store: InMemoryAgentStore = field(default_factory=InMemoryAgentStore)
    switches: InMemorySwitchStore = field(default_factory=InMemorySwitchStore)
    external_writes: InMemoryExternalWriteStore = field(default_factory=InMemoryExternalWriteStore)
    acts: AgentActivities = None  # type: ignore[assignment]

    @property
    def client(self):
        return self.wf_env.client


@pytest_asyncio.fixture(scope="session", autouse=True)
async def temporal_server():
    """The one Temporal time-skipping server of the session."""
    set_server(await WorkflowEnvironment.start_time_skipping())
    yield
    server = current_server()
    set_server(None)
    await server.shutdown()


@pytest.fixture
async def temporal_scope(temporal_server):
    """The shared server with this test's own task queue; its workflows end with the test."""
    scope = TemporalScope(current_server())
    yield scope
    await scope.finish()
    await replace_server_if_stuck()


@pytest.fixture
async def harness(agents, temporal_scope):
    wf_env = temporal_scope
    h = Harness(
        wf_env=wf_env,
        agents=agents,
        llm=ScriptedLLMClient(),
        slack=FakeSlack(emails={ALICE: "alice@example.com", BOB: "bob@example.com"}),
        notion=make_fake_notion(),
        history=InMemoryHistoryStore(),
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        tool_outputs=InMemoryToolOutputStore(),
        agent_store=seeded_agent_store(agents),
    )
    health = InMemoryConnectorHealthStore()

    async def slack_for(tenant_id):
        return h.slack

    async def admins_for(tenant_id):
        return ()

    acts = AgentActivities(
        settings=Settings(),
        registry=TenantRegistry({TENANT: runtime_for(agents, h.slack, h.notion)}),
        history=h.history,
        idem=h.idem,
        links=h.links,
        llm=h.llm,
        tool_outputs=h.tool_outputs,
        audit=h.audit,
        agents=h.agent_store,
        switches=h.switches,
        external_writes=h.external_writes,
        connector_health=health,
        connector_checker=ConnectorHealthChecker(
            health,
            h.audit,
            h.idem,
            InMemoryMemberStore(),
            slack_for=slack_for,
            admins_for=admins_for,
        ),
    )
    h.acts = acts
    # The tests wait for no real seconds: a take-over looks again at once.
    acts.visibility_interval = 0
    runs = TriggerRunActivities(acts, "https://console.example")
    worker = Worker(
        wf_env.client,
        task_queue=wf_env.task_queue,
        workflows=[ConversationWorkflow, TaskWorkflow, TriggerRunWorkflow],
        activities=acts.all() + runs.all(),
        interceptors=[wf_env.children],
    )
    async with worker:
        yield h


async def eventually(check, timeout: float = 10.0, interval: float = 0.05):
    """Poll ``check`` (sync or async) in real time until it returns truthy."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        result = check()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return result
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(interval)


# --- Knowledge fixtures: agents with page grants, indexed from a fake Notion tree.

ROOT_A = "aaaaaaaa-0000-0000-0000-000000000001"
ROOT_B = "bbbbbbbb-0000-0000-0000-000000000001"
PAGE_A1 = "aaaaaaaa-0000-0000-0000-000000000002"
PAGE_A2 = "aaaaaaaa-0000-0000-0000-000000000003"
PAGE_B1 = "bbbbbbbb-0000-0000-0000-000000000002"


def knowledge_agents_dict() -> dict:
    """``it-helper`` reads root A, ``hr-helper`` reads root B, ``plain`` has no pages."""
    raw = agents_dict()
    base = raw["agents"]["it-helper"]
    hr = copy.deepcopy(base)
    hr["name"] = "HR helper"
    plain = copy.deepcopy(base)
    plain["name"] = "Plain helper"
    # Not the default agent and not routed to any channel, so without its own audience
    # the audience check would refuse it in the channel the knowledge tests talk in.
    plain["audience"] = {"channels": ["C_GENERAL"], "dm": "everyone"}
    base["grants"]["notion"]["pages"] = [{"id": ROOT_A, "name": "IT wiki"}]
    hr["grants"]["notion"]["pages"] = [{"id": ROOT_B, "name": "HR wiki"}]
    raw["agents"]["hr-helper"] = hr
    raw["agents"]["plain"] = plain
    return raw


def a_tree() -> dict:
    """Three levels: the IT wiki, a Laptops page, and a Batteries page under it."""
    return {
        "title": "IT wiki",
        "blocks": [
            text_block("heading_1", "VPN"),
            text_block("paragraph", "Reset your VPN password at the portal."),
        ],
        "children": [
            {
                "id": PAGE_A1,
                "title": "Laptops",
                "blocks": [text_block("paragraph", "Laptops are replaced every three years.")],
                "children": [
                    {
                        "id": PAGE_A2,
                        "title": "Batteries",
                        "blocks": [text_block("paragraph", "Swollen batteries must be reported.")],
                    }
                ],
            }
        ],
    }


def b_tree() -> dict:
    return {
        "title": "HR wiki",
        "blocks": [text_block("paragraph", "Parental leave lasts sixteen weeks.")],
        "children": [
            {
                "id": PAGE_B1,
                "title": "Benefits",
                "blocks": [text_block("paragraph", "Dental cover starts after one month.")],
            }
        ],
    }


@dataclass
class KnowledgeHarness(Harness):
    knowledge: InMemoryKnowledgeStore = None  # type: ignore[assignment]
    embedder: FakeEmbedder = None  # type: ignore[assignment]
    acts: AgentActivities = None  # type: ignore[assignment]
    budgets: InMemoryBudgetStore = None  # type: ignore[assignment]
    usage_store: InMemoryUsageStore = None  # type: ignore[assignment]
    reads: InMemoryKnowledgeReadStore = field(default_factory=InMemoryKnowledgeReadStore)


@pytest.fixture
async def kharness(temporal_scope):
    cfg = parse_agents_config(knowledge_agents_dict())
    wf_env = temporal_scope
    notion = make_fake_notion()
    notion.add_page_tree(ROOT_A, a_tree())
    notion.add_page_tree(ROOT_B, b_tree())
    h = KnowledgeHarness(
        wf_env=wf_env,
        agents=cfg,
        llm=ScriptedLLMClient(),
        slack=FakeSlack(emails={ALICE: "alice@example.com", BOB: "bob@example.com"}),
        notion=notion,
        history=InMemoryHistoryStore(),
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        tool_outputs=InMemoryToolOutputStore(),
        knowledge=InMemoryKnowledgeStore(),
        embedder=FakeEmbedder(),
        agent_store=seeded_agent_store(cfg),
        budgets=InMemoryBudgetStore(),
        usage_store=InMemoryUsageStore(),
    )
    registry = TenantRegistry({TENANT: runtime_for(cfg, h.slack, notion)})
    h.acts = AgentActivities(
        settings=Settings(),
        registry=registry,
        history=h.history,
        idem=h.idem,
        links=h.links,
        llm=h.llm,
        tool_outputs=h.tool_outputs,
        audit=h.audit,
        agents=h.agent_store,
        knowledge=h.knowledge,
        embedder=h.embedder,
        switches=h.switches,
    )
    index_acts = IndexActivities(
        registry,
        h.knowledge,
        h.embedder,
        h.agent_store,
        switches=h.switches,
        budgets=BudgetGuard(h.budgets, h.usage_store, ttl_seconds=0),
        reads=h.reads,
    )
    worker = Worker(
        wf_env.client,
        task_queue=wf_env.task_queue,
        workflows=[ConversationWorkflow, TaskWorkflow, IndexingWorkflow, PageRefreshWorkflow],
        activities=h.acts.all() + index_acts.all(),
        interceptors=[wf_env.children],
    )
    async with worker:
        yield h


# --- Drive fixtures: an agent with a Drive folder grant, indexed from a fake Drive tree.


@dataclass
class DriveHarness(KnowledgeHarness):
    google: object = None  # type: ignore[assignment]
    drive_connections: InMemoryDriveConnectionStore = None  # type: ignore[assignment]


@pytest.fixture
async def dharness(temporal_scope):
    from agentos.usage import utcnow
    from tests.helpers.drive import drive_account_email, drive_agents_dict, make_drive_google

    cfg = parse_agents_config(drive_agents_dict())
    wf_env = temporal_scope
    google = make_drive_google()
    email = drive_account_email(google)
    drive_connections = InMemoryDriveConnectionStore()
    await drive_connections.connect(TENANT, email, utcnow())
    h = DriveHarness(
        wf_env=wf_env,
        agents=cfg,
        llm=ScriptedLLMClient(),
        slack=FakeSlack(emails={ALICE: "alice@example.com", BOB: "bob@example.com"}),
        notion=make_fake_notion(),
        history=InMemoryHistoryStore(),
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        tool_outputs=InMemoryToolOutputStore(),
        knowledge=InMemoryKnowledgeStore(),
        embedder=FakeEmbedder(),
        agent_store=seeded_agent_store(cfg),
        budgets=InMemoryBudgetStore(),
        usage_store=InMemoryUsageStore(),
        google=google,
        drive_connections=drive_connections,
    )
    registry = TenantRegistry(
        {TENANT: runtime_for(cfg, h.slack, h.notion, drive=DriveReader(google, email))}
    )
    h.acts = AgentActivities(
        settings=Settings(),
        registry=registry,
        history=h.history,
        idem=h.idem,
        links=h.links,
        llm=h.llm,
        tool_outputs=h.tool_outputs,
        audit=h.audit,
        agents=h.agent_store,
        knowledge=h.knowledge,
        embedder=h.embedder,
        switches=h.switches,
        google=google,
        drive_connections=drive_connections,
    )
    drive_acts = DriveIndexActivities(
        registry,
        h.knowledge,
        h.embedder,
        h.agent_store,
        google,
        drive_connections,
        switches=h.switches,
        budgets=BudgetGuard(h.budgets, h.usage_store, ttl_seconds=0),
        reads=h.reads,
    )
    worker = Worker(
        wf_env.client,
        task_queue=wf_env.task_queue,
        workflows=[ConversationWorkflow, TaskWorkflow, DriveIndexingWorkflow],
        activities=h.acts.all() + drive_acts.all(),
        interceptors=[wf_env.children],
    )
    async with worker:
        yield h


# --- Two tenants in one deployment, each with its own Slack and Notion fakes.

GLOBEX = "globex"
GLOBEX_TEAM = "T0GLOBEX"
ACME_WORKSPACE = "ws-acme"
GLOBEX_WORKSPACE = "ws-globex"


def tenant_dict(tenant: str, team: str, workspace: str, suffix: str) -> dict:
    """A tenant's config that names its own secret variables (``*_<SUFFIX>``)."""
    raw = agents_dict()
    raw["tenant_id"] = tenant
    raw["slack_team_id"] = team
    raw["notion_workspace_id"] = workspace
    raw["secrets"] = {
        "slack_bot_token_env": f"SLACK_BOT_TOKEN_{suffix}",
        "notion_token_env": f"NOTION_TOKEN_{suffix}",
        "notion_webhook_token_env": f"NOTION_WEBHOOK_VERIFICATION_TOKEN_{suffix}",
    }
    return raw


def two_tenant_dicts() -> tuple[dict, dict]:
    return (
        tenant_dict(TENANT, TEAM, ACME_WORKSPACE, "ACME"),
        tenant_dict(GLOBEX, GLOBEX_TEAM, GLOBEX_WORKSPACE, "GLOBEX"),
    )


@dataclass
class TwoTenantHarness:
    wf_env: TemporalScope
    tenants: TenantsConfig
    registry: TenantRegistry
    llm: ScriptedLLMClient
    slacks: dict[str, FakeSlack]
    notions: dict[str, FakeNotionAPI]
    history: InMemoryHistoryStore

    @property
    def client(self):
        return self.wf_env.client


@pytest.fixture
async def two_tenants(temporal_scope):
    acme_raw, globex_raw = two_tenant_dicts()
    tenants = TenantsConfig.of(parse_agents_config(acme_raw), parse_agents_config(globex_raw))
    wf_env = temporal_scope
    # Each tenant's Slack client answers for its own workspace, as the real one does.
    slacks = {
        t: FakeSlack(emails={ALICE: "alice@example.com"}, team_id=cfg.slack_team_id)
        for t, cfg in tenants.tenants.items()
    }
    notions = {t: make_fake_notion() for t in tenants.tenants}
    registry = TenantRegistry(
        {t: runtime_for(cfg, slacks[t], notions[t]) for t, cfg in tenants.tenants.items()}
    )
    h = TwoTenantHarness(
        wf_env=wf_env,
        tenants=tenants,
        registry=registry,
        llm=ScriptedLLMClient(),
        slacks=slacks,
        notions=notions,
        history=InMemoryHistoryStore(),
    )
    acts = AgentActivities(
        settings=Settings(),
        registry=registry,
        history=h.history,
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        llm=h.llm,
        tool_outputs=InMemoryToolOutputStore(),
        audit=InMemoryAuditStore(),
        agents=seeded_agent_store(*tenants.tenants.values()),
    )
    worker = Worker(
        wf_env.client,
        task_queue=wf_env.task_queue,
        workflows=[ConversationWorkflow, TaskWorkflow],
        activities=acts.all(),
        interceptors=[wf_env.children],
    )
    async with worker:
        yield h


@pytest.fixture(autouse=True)
def _publish_acknowledges_widening(request, monkeypatch):
    """Most tests are about something else, and a first publish widens access, so a direct
    ``ControlPlane.publish_version`` call acknowledges it unless the test says otherwise.
    ``test_grant_review`` exercises the acknowledgement itself and gets the real behaviour."""
    if request.module.__name__.endswith("test_grant_review"):
        return
    from agentos.control import ControlPlane

    real = ControlPlane.publish_version

    async def publish(self, *args, **kwargs):
        kwargs.setdefault("acknowledge_widening", True)
        return await real(self, *args, **kwargs)

    monkeypatch.setattr(ControlPlane, "publish_version", publish)
