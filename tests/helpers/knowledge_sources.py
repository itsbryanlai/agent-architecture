"""One agent reading both Notion and Drive, with a connector-health checker, for the tests
of a search whose sources answer the re-check with errors. Fakes only."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
from notion_client.errors import APIResponseError
from temporalio.testing import ActivityEnvironment

from agentos.activities import AgentActivities
from agentos.agent_store import seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.config import Settings, parse_agents_config
from agentos.connector_health import ConnectorHealthChecker, InMemoryConnectorHealthStore
from agentos.connectors.drive import DriveReader
from agentos.connectors.google_iam import GoogleError
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.knowledge.embedder import FakeEmbedder
from agentos.knowledge.store import InMemoryKnowledgeStore, PageSync
from agentos.llm import ScriptedLLMClient
from agentos.members import InMemoryMemberStore
from agentos.slack_client import FakeSlack
from agentos.stores import (
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.switches import DRIVE, NOTION
from agentos.tenants import TenantRegistry, runtime_for
from tests.conftest import ROOT_A, TENANT, a_tree, make_fake_notion
from tests.helpers.drive import (
    DRIVE_DOC,
    DRIVE_NESTED_DOC,
    DRIVE_SCOPE,
    drive_account_email,
    drive_agents_dict,
    make_drive_google,
)
from tests.helpers.knowledge import SCOPE_A, call, plain, turn_ctx

NOTION_TEXT = "Reset your VPN password at the portal."
GUIDE_TEXT = "VPN password reset guide kept in Drive."
NESTED_TEXT = "Laptops and VPN tokens are replaced every three years."
NOTION_NOTE = "Notion could not be checked"
DRIVE_NOTE = "Google Drive could not be checked"

CONNECTED_AT = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)


class BothSources:
    """What ``both_sources`` built, and what a test reads back."""

    def __init__(self, acts, notion, google, slack, health, outputs):
        self.acts, self.notion, self.google, self.slack = acts, notion, google, slack
        self.health, self.outputs = health, outputs
        self.llm = acts.llm

    def refuse(self, source: str) -> None:
        """The source refuses the re-check. Drive confirms the first file and refuses the
        second, so a confirmed passage is there to be left out."""
        if source == NOTION:
            self.notion.fail_retrieves(_notion_error("unauthorized", 401))
        else:
            self.google.drive_get_errors[DRIVE_NESTED_DOC] = GoogleError(
                "permission_denied", status=401
            )

    def unavailable(self, source: str) -> None:
        """The source answers the re-check with a 503."""
        if source == NOTION:
            self.notion.fail_retrieves(_notion_error("service_unavailable", 503))
        else:
            self.google.drive_get_errors[DRIVE_NESTED_DOC] = GoogleError("unavailable", status=503)

    async def search(self):
        """Run search_knowledge as an activity; return (stored output, result)."""
        result = await ActivityEnvironment().run(
            self.acts.run_read_tool, turn_ctx("it-helper"), "conv", call("tu", GUIDE_TEXT), 1
        )
        return (await self.outputs.get_many(TENANT, "conv", ["tu"]))["tu"][0], result

    def dms(self) -> list[str]:
        return [
            kw["text"]
            for name, kw in self.slack.calls
            if name == "post_message" and kw["channel"] == "D-U_ADMIN"
        ]


def _notion_error(code: str, status: int) -> APIResponseError:
    return APIResponseError(code, status, "no", httpx.Headers(), "", None, None)


async def both_sources(
    sources=(NOTION, DRIVE), connected_for: timedelta = timedelta(hours=1)
) -> BothSources:
    """``it-helper`` granted a Notion page and a Drive folder (or one of them), its chunks
    stored, its Drive account connected ``connected_for`` ago."""
    raw = drive_agents_dict()
    grants = raw["agents"]["it-helper"]["grants"]
    if NOTION in sources:
        grants["notion"]["pages"] = [{"id": ROOT_A, "name": "IT wiki"}]
    if DRIVE not in sources:
        del grants["drive"]
    cfg = replace(parse_agents_config(raw), admins=("U_ADMIN",))
    notion, google, slack = make_fake_notion(), make_drive_google(), FakeSlack()
    notion.add_page_tree(ROOT_A, a_tree())

    knowledge, embedder = InMemoryKnowledgeStore(), FakeEmbedder()
    chunks = {
        NOTION: [(SCOPE_A, plain(ROOT_A), NOTION_TEXT)],
        DRIVE: [
            (DRIVE_SCOPE, DRIVE_DOC, GUIDE_TEXT),
            (DRIVE_SCOPE, DRIVE_NESTED_DOC, NESTED_TEXT),
        ],
    }
    for source in sources:
        for scope, page_id, text in chunks[source]:
            [vector] = await embedder.embed([text])
            await knowledge.replace_page(
                TENANT,
                scope,
                page_id,
                "Title",
                "https://example.com",
                "hash",
                [(text, vector)],
                PageSync(embed_model=embedder.model),
            )

    drive_connections = InMemoryDriveConnectionStore()
    email = drive_account_email(google)
    await drive_connections.connect(TENANT, email, CONNECTED_AT)
    health, audit, idem = (
        InMemoryConnectorHealthStore(),
        InMemoryAuditStore(),
        InMemoryIdempotencyStore(),
    )

    async def slack_for(tenant_id):
        return slack

    async def admins_for(tenant_id):
        return cfg.admins

    def now():
        return CONNECTED_AT + connected_for

    outputs = InMemoryToolOutputStore()
    acts = AgentActivities(
        settings=Settings(),
        registry=TenantRegistry(
            {TENANT: runtime_for(cfg, slack, notion, drive=DriveReader(google, email))}
        ),
        history=InMemoryHistoryStore(),
        idem=idem,
        links=InMemoryTaskLinkStore(),
        llm=ScriptedLLMClient(),
        tool_outputs=outputs,
        audit=audit,
        agents=seeded_agent_store(cfg),
        knowledge=knowledge,
        embedder=embedder,
        google=google,
        drive_connections=drive_connections,
        connector_health=health,
        connector_checker=ConnectorHealthChecker(
            health,
            audit,
            idem,
            InMemoryMemberStore(),
            slack_for=slack_for,
            admins_for=admins_for,
            clock=now,
        ),
    )
    acts.clock = now
    return BothSources(acts, notion, google, slack, health, outputs)
