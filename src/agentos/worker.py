"""The Temporal worker: runs both workflows and every activity.

Real clients are built here, at startup, one Slack client and one Notion
client for each tenant. Both tokens are resolved from the tenant's encrypted
credential row first, else the environment variable its config names; a missing
Slack token fails with a message naming the tenant and the variable (never its
value). A tenant with no Notion token is served Slack-only. A token connected
in the console while the worker runs reaches it on the next directory refresh.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime
from functools import partial
from urllib.parse import urlparse

from psycopg_pool import AsyncConnectionPool
from temporalio.worker import Worker

from agentos.activities import AgentActivities
from agentos.agent_health import (
    AgentHealthChecker,
    PostgresAgentHealthStore,
    connection_changes,
    run_health_refresh,
)
from agentos.agent_store import (
    PostgresAgentStore,
    published_tenants,
    startup_agent_failure,
)
from agentos.alert_checks import (
    CONNECTOR_LOOK_SECONDS,
    HOURLY_LOOK_SECONDS,
    keep_looking,
    look_at_connectors,
    look_at_nightly_runs,
    look_at_spend,
)
from agentos.alerts import Alerts, PostgresAlertStore
from agentos.approval_policy import PostgresApprovalPolicyStore
from agentos.audience_pauses import PostgresPauseStore
from agentos.audience_watch import AudienceWatchActivities
from agentos.audit import PostgresAuditStore
from agentos.budgets import BudgetGuard, PostgresBudgetStore
from agentos.config import (
    EMBED_DIMENSIONS,
    PROVIDER_QWEN,
    SETUP_SLOTS,
    SETUP_TASK_QUEUE,
    SLACK_DIRECTORY_SLOTS,
    SLACK_DIRECTORY_TASK_QUEUE,
    TASK_QUEUE,
    TEST_TASK_QUEUE,
    AgentsConfig,
    ConfigError,
    Settings,
    TenantsConfig,
    decisions_on,
    event_triggers_on,
    load_settings,
    partners_on,
    triggers_on,
    validate_worker_capacity,
)
from agentos.connector_health import (
    ConnectorHealthChecker,
    PostgresConnectorHealthStore,
    run_connector_health_refresh,
)
from agentos.connectors.drive import DriveReader
from agentos.connectors.google_iam import GoogleError, accounts_from_settings
from agentos.connectors.notion import NotionAPI, RealNotionAPI
from agentos.connectors.registry import Connections
from agentos.content_store import PostgresContentStore
from agentos.creator_access import CreatorAccessActivities, PostgresCreatorAccessStore
from agentos.credentials import PostgresCredentialStore, TenantCredentials
from agentos.crypto_keys import (
    KeyStore,
    TenantKeyError,
    build_key_store,
    check_keys,
    start_key_refresh,
    startup_key_failure,
)
from agentos.custom_connectors import PostgresCustomConnectorStore, name_of
from agentos.custom_systems import CustomSystems, custom_systems_on
from agentos.decision_check_activities import DecisionCheckActivities
from agentos.decision_checks import PostgresDecisionCheckStore
from agentos.drive_connections import PostgresDriveConnectionStore
from agentos.findings import PostgresFindingsStore
from agentos.google_connections import (
    PostgresCalendarConnectionStore,
    PostgresGoogleAddressStore,
    google_services,
    user_refresh_tokens,
)
from agentos.grant_picks import PostgresGrantPickStore
from agentos.knowledge.drive_indexing import DriveIndexActivities
from agentos.knowledge.embedder import Embedder, OpenAICompatibleEmbedder
from agentos.knowledge.indexing import IndexActivities
from agentos.knowledge.reading import ScopeReading
from agentos.knowledge.reads import PostgresKnowledgeReadStore
from agentos.knowledge.store import PostgresKnowledgeStore
from agentos.llm import AnthropicLLMClient, LLMClient, QwenLLMClient
from agentos.members import PostgresMemberStore
from agentos.plane_factory import build_plane
from agentos.retention import PostgresRetentionStore, RetentionActivities
from agentos.rollout_store import PostgresRolloutStore
from agentos.schedules import refresh_schedules_once, run_schedule_refresh
from agentos.schema_version import require_current_schema
from agentos.setup_activities import SetupActivities
from agentos.slack_client import RealSlackPoster, SlackPoster
from agentos.slack_directory import PostgresSlackDirectoryStore, SlackDirectoryActivities
from agentos.stores import (
    PostgresExternalWriteStore,
    PostgresHistoryStore,
    PostgresIdempotencyStore,
    PostgresTaskLinkStore,
    PostgresToolOutputStore,
)
from agentos.switches import PostgresSwitchStore
from agentos.system_check import SystemCheckActivities
from agentos.tasks import PostgresTaskStore
from agentos.temporal_client import build_temporal_client
from agentos.tenant_store import PostgresTenantStore, TenantDirectory, TenantSource, startup_tenants
from agentos.tenants import RegistrySync, TenantRegistry, build_registry
from agentos.test_sets import PostgresTestSetStore
from agentos.threads import PostgresOwnerPingStore, PostgresThreadStore
from agentos.trigger_events import PASS_SECONDS, TriggerEvents
from agentos.trigger_runs import TriggerRunActivities
from agentos.trigger_schedules import TriggerSchedules
from agentos.trigger_store import PostgresTriggerStore
from agentos.trigger_watches import PostgresWatchStore
from agentos.unit_of_work import PostgresUnitOfWork
from agentos.usage import PostgresUsageStore, Prices, UsageRecorder, load_prices, utcnow
from agentos.weekly_findings import WeeklyFindingsActivities
from agentos.workflows.audience_watch import AudienceWatchWorkflow
from agentos.workflows.conversation import ConversationWorkflow
from agentos.workflows.creator_access import CreatorAccessWorkflow
from agentos.workflows.decision_check import DecisionCheckWorkflow
from agentos.workflows.drive_indexing import DriveIndexingWorkflow
from agentos.workflows.findings import FindingsWorkflow
from agentos.workflows.indexing import IndexingWorkflow
from agentos.workflows.page_refresh import PageRefreshWorkflow
from agentos.workflows.retention import RetentionWorkflow
from agentos.workflows.rollout import RolloutWorkflow
from agentos.workflows.setup_turn import SetupTurnWorkflow
from agentos.workflows.slack_directory import SlackDirectoryWorkflow
from agentos.workflows.system_check import SystemCheckWorkflow
from agentos.workflows.task import TaskWorkflow
from agentos.workflows.test_run import TestRunWorkflow
from agentos.workflows.trigger_run import TriggerRunWorkflow


def build_llm(settings: Settings) -> LLMClient:
    """Build the model client for the provider chosen in settings.

    Anthropic is the default; Qwen is used only when the provider setting says
    so. Only the chosen provider's key is required.
    """
    if settings.llm_provider == PROVIDER_QWEN:
        return QwenLLMClient(
            settings.require("qwen_api_key"),
            settings.require("qwen_base_url"),
            settings.model,
            settings.qwen_thinking,
        )
    return AnthropicLLMClient(settings.require("anthropic_api_key"), settings.model)


def build_embedder(settings: Settings, tenants: TenantsConfig, http_client=None) -> Embedder | None:
    """Build the embedder, only when some published agent of any tenant has a knowledge grant
    (a Notion page or a Drive folder/file).

    ``tenants`` carries each tenant's published agents (``published_tenants``).

    The embedder is the platform's own, shared by every tenant. Agents without
    knowledge need no embedding settings, so the Anthropic provider keeps
    working without them. Returns None when no agent has a knowledge grant. When
    ``AGENTOS_EMBED_BASE_URL`` is set, that endpoint is used and no Qwen setting is needed
    (a local server needs no key, but the SDK requires a non-empty string). Otherwise the
    Qwen settings are used.
    """
    if not any(
        agent.grants.notion_pages or agent.grants.drive
        for config in tenants.tenants.values()
        for agent in config.agents.values()
    ):
        return None
    if settings.embed_base_url:
        return OpenAICompatibleEmbedder(
            settings.embed_api_key or "not-needed",
            settings.embed_base_url,
            settings.embed_model,
            EMBED_DIMENSIONS,
            http_client=http_client,
        )
    return OpenAICompatibleEmbedder(
        settings.require("qwen_api_key"),
        settings.require("qwen_base_url"),
        settings.embed_model,
        EMBED_DIMENSIONS,
        http_client=http_client,
    )


async def warn_pages_without_model(store, tenant_ids, logger) -> int:
    """Log a warning per tenant that has indexed pages with no recorded embedding model.

    Such pages predate the model column. Search skips them until one indexing run
    (`index_knowledge --wait`) reads them again. Returns the total.
    """
    total = 0
    for tenant_id in tenant_ids:
        count = await store.count_pages_without_model(tenant_id)
        if count:
            logger.warning(
                "tenant_id=%s knowledge pages=%d have no embedding model and are not searched; "
                "run `uv run python -m agentos.index_knowledge --wait` once",
                tenant_id,
                count,
            )
        total += count
    return total


def startup_price_failure(
    prices: Prices, prices_path: str, models: list[str], at: datetime | None = None
) -> str | None:
    """A message naming each model that has no price entry in effect today, else None.

    A model with no price is recorded with no cost, and a budget then stops its scope
    because the spend cannot be measured, so the worker refuses to start without one.
    """
    when = at or utcnow()
    missing = [m for m in dict.fromkeys(models) if prices.entry_for(m, when) is None]
    if not missing:
        return None
    names = ", ".join(f"'{m}'" for m in missing)
    return (
        f"no price for model {names} in {prices_path} on {when.date()}. Add an entry for "
        "each (its header says how, and how to match a dated name) and start again."
    )


# How often the worker re-reads the tenants table. Short, because an activity for a
# tenant the worker does not know yet retries until a pass picks the tenant up.
TENANT_SYNC_SECONDS = 5.0


async def admit_new_tenant(
    config: AgentsConfig,
    keys: KeyStore,
    log: logging.Logger,
) -> str | None:
    """The start-up work for a tenant that appears while the worker runs.

    Its encryption key must be usable, or it is not served until it is. Its published
    agents' grants are checked by the health refresh once the tenant is served; a
    broken grant disables that agent, never the tenant or the worker.
    """
    problems = check_keys(keys, [config.tenant_id])
    if problems:
        return "; ".join(problems)
    return None


async def build_tenant_clients(
    tenants: TenantsConfig,
    directory: TenantSource,
    settings: Settings,
    credentials: TenantCredentials,
    keys: KeyStore,
    log: logging.Logger,
    slack_factory: Callable[[str], SlackPoster] = RealSlackPoster,
    notion_factory: Callable[[str], NotionAPI] = RealNotionAPI,
    drive: Callable[[AgentsConfig], Awaitable[DriveReader | None]] | None = None,
) -> tuple[TenantRegistry, RegistrySync]:
    """The worker's tenant clients at start-up, and the sync that keeps them current.

    The registry carries the directory's stored-but-disabled marks from the start, so a
    restart ends a disabled tenant's pending work cleanly before the first sync pass.
    Both resolve each tenant's tokens through ``TenantCredentials``: the encrypted
    credential row first, else the environment variable the tenant's settings name.
    A tenant connected only in the console is served with no variable exported, and
    a token connected or replaced while the worker runs rebuilds that tenant's
    client on the next sync, as a Slack reinstall does. The health check reads its
    Notion client from this registry, so it checks with the connected token too.
    ``drive`` resolves each tenant's Drive reader from its connection row, so a tenant
    admitted after start-up and a rebuilt runtime both carry it.
    """
    registry = await build_registry(
        tenants,
        settings,
        slack_factory,
        notion_factory,
        slack_token=credentials.slack_bot_token,
        notion_token=credentials.notion_token,
        drive=drive,
    )
    # The first sync pass is an interval away; until it lands, a stored-but-disabled
    # tenant would look not-yet-loaded and its pending work would retry, not end cleanly.
    registry.set_disabled(set(await directory.disabled_tenants()))
    sync = RegistrySync(
        directory,
        registry,
        slack_factory,
        notion_factory,
        admit=lambda config: admit_new_tenant(config, keys, log),
        slack_token=credentials.slack_bot_token,
        notion_token=credentials.notion_token,
        on_drop=credentials.forget,
        drive=drive,
    )
    return registry, sync


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    log = logging.getLogger("agentos.worker")
    settings = load_settings()
    try:
        validate_worker_capacity(settings)
        systems_on = custom_systems_on(settings)
    except ConfigError as err:
        raise SystemExit(str(err)) from err
    llm = build_llm(settings)
    prices = load_prices(settings.prices_path)
    pool = AsyncConnectionPool(settings.require("database_url"), open=False, **settings.pool_args())
    await pool.open()
    try:
        await require_current_schema(pool)
        directory = TenantDirectory(PostgresTenantStore(pool))
        tenants = await startup_tenants(directory)
        try:
            keys = await build_key_store(settings, pool)
        except TenantKeyError as err:
            raise SystemExit(str(err)) from err
        key_failure = startup_key_failure(keys, tenants.tenants)
        if key_failure:
            raise SystemExit(key_failure)
        credentials = TenantCredentials(PostgresCredentialStore(pool), keys)
        agent_store = PostgresAgentStore(pool)
        agent_failure = await startup_agent_failure(agent_store, tenants)
        if agent_failure:
            raise SystemExit(agent_failure)
        published = await published_tenants(agent_store, tenants)
        embedder = build_embedder(settings, published)
        # The deployment's Google client (None when Drive is not set up). A malformed key
        # fails at start-up, never at the first read, like the console's connect.
        try:
            google = accounts_from_settings(
                settings.google_project_id,
                settings.google_service_account_key,
                settings.google_oauth_client_id,
                settings.google_oauth_client_secret,
            )
        except GoogleError as err:
            raise SystemExit(str(err)) from err
        drive_connections = PostgresDriveConnectionStore(pool)
        calendar_connections = PostgresCalendarConnectionStore(pool)
        if google is not None:
            # An agent user's reads trade its stored refresh token (D-53).
            google.use_user_tokens(
                user_refresh_tokens(
                    PostgresGoogleAddressStore(pool),
                    google_services(drive_connections, calendar_connections),
                    credentials,
                )
            )
        price_failure = startup_price_failure(
            prices,
            settings.prices_path,
            [settings.model] + ([embedder.model] if embedder is not None else []),
        )
        if price_failure:
            raise SystemExit(price_failure)

        # The tenant's Drive reader comes from its connection row, resolved like its Notion
        # token: a tenant admitted after start-up and a rebuilt runtime both carry it.
        # Indexing and search read the row fresh besides, so a connect while the worker
        # runs reaches them on the next run.
        async def drive_reader(config: AgentsConfig) -> DriveReader | None:
            if google is None:
                return None
            row = await drive_connections.get(config.tenant_id)
            return DriveReader(google, row.service_account_email) if row is not None else None

        registry, tenant_sync = await build_tenant_clients(
            tenants, directory, settings, credentials, keys, log, drive=drive_reader
        )
        audit_store = PostgresAuditStore(pool)
        idempotency = PostgresIdempotencyStore(pool)
        members = PostgresMemberStore(pool)
        health = PostgresAgentHealthStore(pool)
        creator_access = PostgresCreatorAccessStore(pool)
        health_checker = AgentHealthChecker(
            registry,
            agent_store,
            health,
            audit_store,
            idempotency,
            members,
            uow=PostgresUnitOfWork(pool),
            creator_access=creator_access,
            connections=Connections(google, drive_connections, calendar_connections),
        )
        # The tenant's connector health (D-55): a broken connection pauses its writes and
        # tells its admins once. Real calls mark a break; the background refresh below
        # re-checks broken connectors only. The gate reads the same store.
        connector_health = PostgresConnectorHealthStore(pool)

        async def connector_slack_for(tenant_id: str):
            return registry.get(tenant_id).slack

        async def connector_admins_for(tenant_id: str):
            return registry.get(tenant_id).config.admins

        custom_connectors = PostgresCustomConnectorStore(pool)
        connector_checker = ConnectorHealthChecker(
            connector_health,
            audit_store,
            idempotency,
            members,
            slack_for=connector_slack_for,
            admins_for=connector_admins_for,
            uow=PostgresUnitOfWork(pool),
            name_of=partial(name_of, custom_connectors),
        )
        # Off, no agent has a tool of such a system and nothing is asked of one.
        systems = None
        if systems_on:
            systems = CustomSystems(
                custom_connectors,
                credentials,
                health=connector_checker,
                audit=audit_store,
                uow=PostgresUnitOfWork(pool),
            )
        # A broken grant disables its agent with the reason; the worker starts and
        # serves every other agent and tenant. Platform-wide problems above still exit.
        # One tenant's check failing never skips the rest: it is logged, and the worker
        # starts; the health refresh checks that tenant's agents again on its cadence.
        for tenant_id in registry.tenants():
            log.info("tenant_id=%s checking grants", tenant_id)
            try:
                await health_checker.check_tenant(tenant_id, published.tenants[tenant_id].agents)
            except Exception as err:  # noqa: BLE001 - one tenant never stops start-up
                log.error(
                    "tenant_id=%s grant check failed error_type=%s", tenant_id, type(err).__name__
                )
        # Provider and model name only; never a key.
        log.info("llm provider=%s model=%s", settings.llm_provider, settings.model)
        if embedder is not None:
            # Host and port only; never a key or a path.
            log.info(
                "embedder model=%s dimensions=%d host=%s",
                embedder.model,
                embedder.dimensions,
                urlparse(settings.embed_base_url or settings.qwen_base_url or "").netloc,
            )
        knowledge = PostgresKnowledgeStore(pool)
        picks = PostgresGrantPickStore(pool)
        reads = PostgresKnowledgeReadStore(pool)
        slack_directory = PostgresSlackDirectoryStore(pool)
        if embedder is not None:
            await warn_pages_without_model(knowledge, registry.tenants(), log)
        budget_guard = BudgetGuard(PostgresBudgetStore(pool), PostgresUsageStore(pool))
        # The guard follows each recorded call, so its cached spend never lags this process's own.
        usage = UsageRecorder(PostgresUsageStore(pool), prices, listener=budget_guard)
        log.info("prices entries=%d path=%s", len(prices.entries), settings.prices_path)
        pauses = PostgresPauseStore(pool)
        switches = PostgresSwitchStore(pool)
        activities = AgentActivities(
            settings=settings,
            registry=registry,
            history=PostgresHistoryStore(pool),
            idem=idempotency,
            links=PostgresTaskLinkStore(pool),
            llm=llm,
            tool_outputs=PostgresToolOutputStore(pool),
            audit=audit_store,
            agents=agent_store,
            knowledge=knowledge,
            embedder=embedder,
            usage=usage,
            budgets=budget_guard,
            pauses=pauses,
            switches=switches,
            external_writes=PostgresExternalWriteStore(pool),
            threads=PostgresThreadStore(pool),
            owner_pings=PostgresOwnerPingStore(pool),
            content=PostgresContentStore(pool),
            health=health,
            tasks=PostgresTaskStore(pool),
            policies=PostgresApprovalPolicyStore(pool),
            test_sets=PostgresTestSetStore(pool),
            google=google,
            drive_connections=drive_connections,
            calendar_connections=calendar_connections,
            connector_health=connector_health,
            connector_checker=connector_checker,
            members=members,
            systems=systems,
            triggers=PostgresTriggerStore(pool),
        )
        watch = AudienceWatchActivities(
            registry,
            agent_store,
            members,
            pauses,
            audit_store,
            idempotency,
        )
        workflows: list = [
            ConversationWorkflow,
            TaskWorkflow,
            AudienceWatchWorkflow,
            RetentionWorkflow,
            CreatorAccessWorkflow,
            FindingsWorkflow,
            SystemCheckWorkflow,
            TriggerRunWorkflow,
            RolloutWorkflow,
        ]
        trigger_runs = TriggerRunActivities(activities, settings.console_url)
        all_activities = (
            activities.all()
            + watch.all()
            + RetentionActivities(PostgresRetentionStore(pool)).all()
            + WeeklyFindingsActivities(
                registry,
                PostgresTenantStore(pool),
                PostgresFindingsStore(pool),
                agent_store,
                members,
                slack_directory,
                activities,
                settings.console_url,
            ).all()
            + CreatorAccessActivities(
                registry,
                agent_store,
                picks,
                credentials,
                creator_access,
                health_checker,
            ).all()
            + SystemCheckActivities(registry, systems).all()
            + trigger_runs.all()
            + DecisionCheckActivities(
                activities, PostgresRolloutStore(pool), reads, PostgresDecisionCheckStore(pool)
            ).all()
        )
        if embedder is not None:
            # Indexing runs only where some published agent has a knowledge grant.
            workflows += [IndexingWorkflow, PageRefreshWorkflow, DriveIndexingWorkflow]
            all_activities += IndexActivities(
                registry,
                knowledge,
                embedder,
                agent_store,
                usage,
                switches,
                budget_guard,
                idempotency,
                picks,
                reads,
            ).all()
            all_activities += DriveIndexActivities(
                registry,
                knowledge,
                embedder,
                agent_store,
                google,
                drive_connections,
                usage,
                switches,
                budget_guard,
                idempotency,
                picks,
                reads,
            ).all()
        client = await build_temporal_client(settings, keys)
        # Every served tenant's nightly schedules (index, retention, creator-access, findings, the Slack directory) are
        # ensured here and kept current by the refresh below, so a tenant added by
        # "Add to Slack" needs no operator command. One tenant's failure is logged with
        # its ID and retried on the next pass; it never stops start-up or serving.
        ensured_schedules: dict[str, tuple[tuple[str, str], ...]] = {}
        trigger_schedules = TriggerSchedules(triggers_on(settings))
        # A switch that is neither on nor off stops the start.
        event_triggers_on(settings)
        partners_on(settings)
        decisions_on(settings)
        # Content is read where it can be embedded; without an embedder no run would end.
        reading = None if embedder is None else ScopeReading(knowledge, reads)
        await refresh_schedules_once(
            client,
            registry,
            agent_store,
            ensured_schedules,
            picks,
            reading,
            slack_directory,
            systems_on,
            trigger_schedules,
        )
        worker = Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=workflows,
            activities=all_activities,
            max_concurrent_activities=settings.max_concurrent_activities,
        )
        # Test runs poll their own queue, so a burst of them never parks the turns and
        # tasks of the main queue. The same activities serve both; only the two
        # workflows of tests are registered here, and they call no write activity.
        test_worker = Worker(
            client,
            task_queue=TEST_TASK_QUEUE,
            workflows=[TestRunWorkflow, DecisionCheckWorkflow],
            activities=all_activities,
            max_concurrent_activities=settings.max_concurrent_activities,
        )

        # The setup assistant acts for the signed-in person through the console's own control
        # plane, so what it may do is decided where a click is.
        async def temporal_client():
            return client

        built = build_plane(
            settings,
            pool,
            keys,
            directory,
            credentials,
            google,
            temporal_client,
        )
        setup_worker = Worker(
            client,
            task_queue=SETUP_TASK_QUEUE,
            workflows=[SetupTurnWorkflow],
            activities=SetupActivities(
                built.setup_store,
                built.setup_access,
                built.setup,
                built.setup_limits,
                llm,
                usage,
                activities,
                settings.model,
            ).all(),
            max_concurrent_activities=SETUP_SLOTS,
        )
        directory_worker = Worker(
            client,
            task_queue=SLACK_DIRECTORY_TASK_QUEUE,
            workflows=[SlackDirectoryWorkflow],
            activities=SlackDirectoryActivities(registry, slack_directory).all(),
            max_concurrent_activities=SLACK_DIRECTORY_SLOTS,
        )
        log.info(
            "tenants=%s worker started on %s, %s, %s and %s",
            ",".join(registry.tenants()),
            TASK_QUEUE,
            TEST_TASK_QUEUE,
            SETUP_TASK_QUEUE,
            SLACK_DIRECTORY_TASK_QUEUE,
        )
        # A tenant added to, changed in or disabled in the database is picked up here,
        # without a restart. Its own start-up work (the key check) runs when it first
        # appears; see ``admit_new_tenant``.
        key_refresh = start_key_refresh(keys)
        refresher = asyncio.create_task(tenant_sync.run(TENANT_SYNC_SECONDS))
        # Unavailable agents are re-checked on the same cadence, bounded per agent, and
        # a newly published version is checked at once: recovery needs no restart.
        health_refresher = asyncio.create_task(
            run_health_refresh(
                health_checker,
                registry,
                agent_store,
                health,
                TENANT_SYNC_SECONDS,
                changes=connection_changes(credentials, connector_health),
            )
        )
        # Broken connectors are re-checked on the same cadence, bounded per connector; a
        # healthy one is never polled (real calls find a break): recovery needs no restart.
        connector_health_refresher = asyncio.create_task(
            run_connector_health_refresh(
                connector_checker,
                registry,
                Connections(google, drive_connections, calendar_connections),
                TENANT_SYNC_SECONDS,
            )
        )
        # A newly admitted tenant, a reinstall or a changed grant gets its schedules on
        # this cadence too, and newly chosen content is read; an unchanged tenant causes
        # no schedule call (fingerprint).
        schedule_refresher = asyncio.create_task(
            run_schedule_refresh(
                client,
                registry,
                agent_store,
                ensured_schedules,
                TENANT_SYNC_SECONDS,
                picks,
                reading,
                slack_directory,
                systems_on,
                trigger_schedules,
            )
        )
        # What only the worker can see is looked at here; the gateway posts it (``alerts``).
        alerts = Alerts(PostgresAlertStore(pool), settings.alert_channel)
        alert_checks = [
            asyncio.create_task(keep_looking(look, seconds))
            for look, seconds in (
                (
                    lambda: look_at_connectors(alerts, registry, connector_health),
                    CONNECTOR_LOOK_SECONDS,
                ),
                (lambda: look_at_nightly_runs(alerts, client, utcnow()), HOURLY_LOOK_SECONDS),
                (
                    lambda: look_at_spend(
                        alerts, registry, budget_guard.budgets, budget_guard.usage, utcnow()
                    ),
                    HOURLY_LOOK_SECONDS,
                ),
            )
        ]
        # Work that starts when something happens: what its lists hold, and the runs for it.
        by_event = TriggerEvents(trigger_runs, PostgresWatchStore(pool), client)
        event_pass = asyncio.create_task(keep_looking(by_event.refresh, PASS_SECONDS))
        try:
            await asyncio.gather(
                worker.run(), test_worker.run(), setup_worker.run(), directory_worker.run()
            )
        finally:
            refresher.cancel()
            health_refresher.cancel()
            connector_health_refresher.cancel()
            schedule_refresher.cancel()
            stopped = [health_refresher, connector_health_refresher, schedule_refresher]
            for check in alert_checks:
                check.cancel()
            stopped.extend(alert_checks)
            event_pass.cancel()
            stopped.append(event_pass)
            if key_refresh is not None:
                key_refresh.cancel()
                stopped.append(key_refresh)
            # Gathered before the pool closes, whether or not a key refresh runs.
            await asyncio.gather(*stopped, return_exceptions=True)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
