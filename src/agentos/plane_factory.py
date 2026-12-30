"""Builds the control plane over the real stores, for the console and for the worker.

Both processes act for a signed-in person through one ``ControlPlane``: the console when the
person clicks, the worker when the setup assistant uses a tool for them. Building it in one
place keeps their checks the same. Each process gives it its own pool, keys and settings.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from functools import partial

from psycopg_pool import AsyncConnectionPool
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from agentos.agent_feedback import PostgresAgentFeedbackStore
from agentos.agent_health import PostgresAgentHealthStore
from agentos.agent_store import PostgresAgentStore
from agentos.approval_policy import PostgresApprovalPolicyStore
from agentos.audience import SlackAudienceInspector
from agentos.audience_pauses import PostgresPauseStore
from agentos.audit import PostgresAuditStore
from agentos.budgets import BudgetGuard, PostgresBudgetStore
from agentos.config import (
    SETUP_TASK_QUEUE,
    TEST_TASK_QUEUE,
    Settings,
    decisions_on,
    event_triggers_on,
    partners_on,
    triggers_on,
)
from agentos.connector_health import ConnectorHealthChecker, PostgresConnectorHealthStore
from agentos.connectors.google_iam import GoogleAccounts
from agentos.connectors.notion import RealNotionAPI
from agentos.control import ControlPlane
from agentos.creator_access import PostgresCreatorAccessStore
from agentos.credentials import TenantCredentials
from agentos.crypto_keys import KeyStore
from agentos.custom_connectors import PostgresCustomConnectorStore, name_of
from agentos.custom_systems import CustomSystems, custom_systems_on
from agentos.decision_checks import RUN_LIMIT as CHECK_LIMIT
from agentos.decision_checks import PostgresDecisionCheckStore
from agentos.drive_connections import PostgresDriveConnectionStore
from agentos.findings import PostgresFindingsStore
from agentos.google_connections import (
    PostgresCalendarConnectionStore,
    PostgresGoogleAddressStore,
)
from agentos.grant_checker import NotionGrantChecker
from agentos.grant_picks import PostgresGrantPickStore
from agentos.knowledge.reads import PostgresKnowledgeReadStore
from agentos.knowledge.store import PostgresKnowledgeStore
from agentos.members import PostgresMemberStore
from agentos.notion_webhook import PostgresWebhookTokenStore, WebhookTokens
from agentos.own_assistant_store import AssistantStore, PostgresAssistantStore
from agentos.request_lists import RequestLists
from agentos.rollout_store import PostgresRolloutStore
from agentos.setup_chat import SetupAccess, SetupChat, SetupLimits
from agentos.setup_store import PostgresSetupStore, SetupStore, SetupTurnRef
from agentos.slack_client import RealSlackPoster, SlackPoster
from agentos.slack_directory import PostgresSlackDirectoryStore
from agentos.stores import PostgresExternalWriteStore, PostgresIdempotencyStore
from agentos.switches import PostgresSwitchStore
from agentos.tasks import PostgresTaskStore
from agentos.tenant_store import PostgresTenantStore, TenantDirectory
from agentos.tenants import require_tenant_secret
from agentos.test_sets import RUN_LIMIT, PostgresTestSetStore
from agentos.trigger_store import PostgresTriggerStore, TriggerLimits
from agentos.trigger_watches import PostgresWatchStore
from agentos.unit_of_work import PostgresUnitOfWork
from agentos.usage import PostgresUsageStore


@dataclass(frozen=True)
class BuiltPlane:
    plane: ControlPlane
    setup: SetupChat
    setup_store: SetupStore
    setup_access: SetupAccess
    setup_limits: SetupLimits
    assistants: AssistantStore
    slack_for: Callable[[str], Awaitable[SlackPoster]]


async def start_setup_turn(client: Client, turn: SetupTurnRef) -> None:
    """Start the turn's one workflow. Nothing happens when it is running or has ever run."""
    # Imported here: the workflow module loads the activities, which most callers never need.
    from agentos.workflows.setup_turn import SetupTurnWorkflow

    try:
        await client.start_workflow(
            SetupTurnWorkflow.run,
            turn,
            id=turn.workflow_id,
            task_queue=SETUP_TASK_QUEUE,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        pass


def build_plane(
    settings: Settings,
    pool: AsyncConnectionPool,
    keys: KeyStore,
    directory: TenantDirectory,
    credentials: TenantCredentials,
    google: GoogleAccounts | None,
    temporal_client: Callable[[], Awaitable[Client]],
    console_url: str | None = None,
) -> BuiltPlane:
    """``google`` already trades the agent users' stored sign-ins (``use_user_tokens``)."""
    apis: dict[str, tuple[str, RealNotionAPI]] = {}

    async def notion_for(tenant_id: str) -> RealNotionAPI:
        # Built on first use and rebuilt when the credential changes (Connect Notion,
        # a reconnect), as the Slack client is; a tenant with no token fails its own
        # publish with a message naming the variable, not the whole process.
        config = directory.latest().get(tenant_id)
        token = await credentials.notion_token(config) or require_tenant_secret(
            config, "notion_token_env"
        )
        entry = apis.get(tenant_id)
        if entry is None or entry[0] != token:
            entry = (token, RealNotionAPI(token))
            apis[tenant_id] = entry
        return entry[1]

    slack_clients: dict[str, tuple[str, RealSlackPoster]] = {}

    async def slack_for(tenant_id: str) -> RealSlackPoster:
        # Built on first use and rebuilt when the credential changes, so a tenant
        # whose Slack token is unavailable fails its own publish with a message
        # naming the cause, not the whole process.
        config = directory.latest().get(tenant_id)
        token = await credentials.slack_bot_token(config)
        entry = slack_clients.get(tenant_id)
        if entry is None or entry[0] != token:
            entry = (token, RealSlackPoster(token, tenant_id=tenant_id))
            slack_clients[tenant_id] = entry
        return entry[1]

    def team_for(tenant_id: str) -> str:
        return directory.latest().get(tenant_id).slack_team_id

    async def connector_admins_for(tenant_id: str):
        return directory.latest().get(tenant_id).admins

    # Connector health (D-55): the settings page reads it; a reconnect marks a broken
    # connector healthy and tells the admins once, like the worker's checks.
    custom_connectors = PostgresCustomConnectorStore(pool)
    connector_checker = ConnectorHealthChecker(
        PostgresConnectorHealthStore(pool),
        PostgresAuditStore(pool),
        PostgresIdempotencyStore(pool),
        PostgresMemberStore(pool),
        slack_for=slack_for,
        admins_for=connector_admins_for,
        uow=PostgresUnitOfWork(pool),
        name_of=partial(name_of, custom_connectors),
    )

    async def start_test_run(tenant_id: str, run_id: str, page_url: str) -> None:
        # Test runs start on Temporal's own queue. A run started with Temporal down fails
        # with a message, and its row is closed as failed.
        from agentos.workflows.test_run import TestRunWorkflow

        client = await temporal_client()
        try:
            await client.start_workflow(
                TestRunWorkflow.run,
                args=[tenant_id, run_id, page_url],
                id=run_id,
                task_queue=TEST_TASK_QUEUE,
                execution_timeout=RUN_LIMIT,
            )
        except WorkflowAlreadyStartedError:
            pass  # a retried start finds the run already going

    async def start_decision_check(tenant_id: str, run_id: str, page_url: str) -> None:
        from agentos.workflows.decision_check import DecisionCheckWorkflow

        client = await temporal_client()
        with suppress(WorkflowAlreadyStartedError):
            await client.start_workflow(
                DecisionCheckWorkflow.run,
                args=[tenant_id, run_id, page_url],
                id=run_id,
                task_queue=TEST_TASK_QUEUE,
                execution_timeout=CHECK_LIMIT,
            )

    async def start_turn(turn: SetupTurnRef) -> None:
        await start_setup_turn(await temporal_client(), turn)

    assistants = PostgresAssistantStore(pool)
    usage = PostgresUsageStore(pool)
    budgets = PostgresBudgetStore(pool)
    switches = PostgresSwitchStore(pool)
    plane = ControlPlane(
        PostgresAgentStore(pool),
        PostgresMemberStore(pool),
        PostgresAuditStore(pool),
        directory,
        NotionGrantChecker(notion_for),
        SlackAudienceInspector(slack_for, team_for),
        usage=usage,
        budgets=budgets,
        pauses=PostgresPauseStore(pool),
        switches=switches,
        unit_of_work=PostgresUnitOfWork(pool),
        grant_picks=PostgresGrantPickStore(pool),
        require_grant_picker=settings.require_grant_picker,
        can_choose_from_notion=bool(settings.notion_oauth_client_id),
        credentials=credentials,
        tenant_store=PostgresTenantStore(pool),
        webhook_tokens=WebhookTokens(PostgresWebhookTokenStore(pool), keys),
        slack_for=slack_for,
        health=PostgresAgentHealthStore(pool),
        creator_access=PostgresCreatorAccessStore(pool),
        feedback_reads=PostgresAgentFeedbackStore(pool),
        policies=PostgresApprovalPolicyStore(pool),
        test_sets=PostgresTestSetStore(pool),
        start_test_run=start_test_run,
        decision_checks=PostgresDecisionCheckStore(pool),
        start_decision_check=start_decision_check,
        rollouts=PostgresRolloutStore(pool),
        drive=None if google is None else PostgresDriveConnectionStore(pool),
        google=google,
        calendar=None if google is None else PostgresCalendarConnectionStore(pool),
        google_addresses=PostgresGoogleAddressStore(pool),
        connector_health=connector_checker,
        knowledge=PostgresKnowledgeStore(pool),
        knowledge_reads=PostgresKnowledgeReadStore(pool),
        slack_directory=PostgresSlackDirectoryStore(pool),
        request_lists=RequestLists(notion_for, PostgresExternalWriteStore(pool)),
        console_url=console_url,
        assistants=assistants,
        findings=PostgresFindingsStore(pool),
        systems=(
            CustomSystems(
                custom_connectors,
                credentials,
                health=connector_checker,
                audit=PostgresAuditStore(pool),
                uow=PostgresUnitOfWork(pool),
            )
            if custom_systems_on(settings)
            else None
        ),
        triggers_on=triggers_on(settings),
        event_triggers_on=event_triggers_on(settings),
        partners_on=partners_on(settings),
        decisions_on=decisions_on(settings),
        triggers=PostgresTriggerStore(pool),
        watches=PostgresWatchStore(pool),
        trigger_limits=TriggerLimits.of(settings),
        tasks=PostgresTaskStore(pool),
    )
    store = PostgresSetupStore(pool, keys)
    access = SetupAccess(plane, switches)
    limits = SetupLimits(
        usage,
        store,
        BudgetGuard(budgets, usage),
        settings.setup_org_limit_usd,
        settings.setup_person_limit_usd,
    )
    chat = SetupChat(access, store, limits, start_turn)
    return BuiltPlane(plane, chat, store, access, limits, assistants, slack_for)
