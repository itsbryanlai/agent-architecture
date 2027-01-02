"""Every served tenant's nightly schedules, ensured by the worker with no operator step."""

import logging
import secrets as token_source
from datetime import UTC, datetime

import pytest

from agentos import ids
from agentos.agent_store import seeded_agent_store
from agentos.config import Settings, agent_definition, parse_agents_config
from agentos.connectors.notion import FakeNotionAPI
from agentos.credentials import InMemoryCredentialStore, TenantCredentials
from agentos.schedules import refresh_schedules_once
from agentos.slack_client import FakeSlack
from agentos.slack_directory import DirectoryEntry, InMemorySlackDirectoryStore
from agentos.tenant_store import (
    InMemoryTenantStore,
    TenantDirectory,
    import_tenant,
    startup_tenants,
)
from agentos.trigger_schedules import TriggerSchedules
from agentos.worker import build_tenant_clients
from tests.conftest import GLOBEX, ROOT_A, ROOT_B, TENANT, knowledge_agents_dict, two_tenant_dicts
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.knowledge import FakeScheduleClient
from tests.helpers.trigger_runs import stored
from tests.helpers.triggers import MONDAY

ROOT_C = "cccccccc-0000-0000-0000-000000000001"


class Clock:
    """A clock the test moves, standing in for ``time.monotonic``."""

    def __init__(self):
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def acme():
    raw = two_tenant_dicts()[0]
    raw["agents"] = knowledge_agents_dict()["agents"]  # it-helper reads A, hr-helper reads B
    return parse_agents_config(raw)


def globex():
    raw = two_tenant_dicts()[1]
    raw["agents"]["it-helper"]["grants"]["notion"]["pages"] = [{"id": ROOT_B, "name": "HR wiki"}]
    return parse_agents_config(raw)


async def start_worker(monkeypatch, store, clock):
    """The worker's start-up tenant wiring over fakes, as production runs it."""
    for suffix in ("ACME", "GLOBEX"):
        monkeypatch.setenv(f"SLACK_BOT_TOKEN_{suffix}", f"slack-{suffix}")
        monkeypatch.setenv(f"NOTION_TOKEN_{suffix}", f"notion-{suffix}")
    directory = TenantDirectory(store, ttl_seconds=5, clock=clock)
    keys = RefreshableKeyStore(
        {(TENANT, 1): token_source.token_bytes(32), (GLOBEX, 1): token_source.token_bytes(32)}
    )
    await keys.refresh()
    credentials = TenantCredentials(InMemoryCredentialStore(), keys)
    registry, sync = await build_tenant_clients(
        await startup_tenants(directory),
        directory,
        Settings(),
        credentials,
        keys,
        logging.getLogger("test"),
        slack_factory=lambda token: FakeSlack(),
        notion_factory=lambda token: FakeNotionAPI(),
    )
    return registry, sync


class FailingScheduleClient(FakeScheduleClient):
    """Creates whose ID starts with ``fail_prefix`` fail, as a Temporal outage would; the
    attribute is the injection point."""

    def __init__(self, fail_prefix=None):
        super().__init__()
        self.fail_prefix = fail_prefix

    async def create_schedule(self, schedule_id, schedule):
        if self.fail_prefix is not None and schedule_id.startswith(self.fail_prefix):
            raise ConnectionError("temporal is down")
        return await super().create_schedule(schedule_id, schedule)


@pytest.mark.parametrize("systems", [False, True], ids=["ours only", "systems of its own"])
async def test_a_newly_admitted_tenant_gets_every_schedule_kind_once(monkeypatch, systems):
    """Fails if a tenant the sync admits misses a schedule kind, gets a duplicate or one for
    systems it can't connect, or has its schedules re-applied on an unchanged pass."""
    store, clock = InMemoryTenantStore(acme()), Clock()
    registry, sync = await start_worker(monkeypatch, store, clock)
    agents = seeded_agent_store(acme(), globex())
    client = FakeScheduleClient()
    ensured: dict = {}
    await refresh_schedules_once(client, registry, agents, ensured, systems=systems)

    await import_tenant(store, globex())
    clock.advance(6)
    assert await sync.sync() == [GLOBEX]
    await refresh_schedules_once(client, registry, agents, ensured, systems=systems)

    assert sorted(e for e in client.log if e[1].startswith(f"{GLOBEX}:")) == sorted(
        [
            ("create", ids.retention_schedule_id(GLOBEX)),
            ("create", ids.creator_access_schedule_id(GLOBEX)),
            ("create", ids.findings_schedule_id(GLOBEX)),
            ("create", ids.index_schedule_id(GLOBEX, ids.knowledge_scope(ROOT_B))),
            *([("create", ids.system_check_schedule_id(GLOBEX))] if systems else []),
        ]
    )
    before = list(client.log)
    await refresh_schedules_once(client, registry, agents, ensured, systems=systems)
    assert client.log == before


async def test_schedule_calls_follow_the_granted_scopes_only(monkeypatch):
    """Fails if a new page grant gets no index schedule on the next pass, a publish that
    changes no grant re-applies schedules, or an unchanged tenant causes a schedule call."""
    store, clock = InMemoryTenantStore(acme()), Clock()
    registry, _sync = await start_worker(monkeypatch, store, clock)
    agents = seeded_agent_store(acme())
    client = FakeScheduleClient()
    ensured: dict = {}
    await refresh_schedules_once(client, registry, agents, ensured)
    before = list(client.log)

    renamed = agent_definition(acme().agents["plain"])
    renamed["name"] = "Renamed helper"
    agents.set_published_unchecked(TENANT, "plain", renamed)
    await refresh_schedules_once(client, registry, agents, ensured)
    assert client.log == before

    granted = agent_definition(acme().agents["plain"])
    granted["grants"]["notion"]["pages"] = [{"id": ROOT_C, "name": "Ops wiki"}]
    agents.set_published_unchecked(TENANT, "plain", granted)
    await refresh_schedules_once(client, registry, agents, ensured)
    delta = client.log[len(before) :]
    assert ("create", ids.index_schedule_id(TENANT, ids.knowledge_scope(ROOT_C))) in delta
    # The pass re-applies index schedules only: retention and creator-access stand.
    assert all(
        op != "delete" and i.startswith(ids.index_schedule_id(TENANT, "")) for op, i in delta
    )

    after = list(client.log)
    await refresh_schedules_once(client, registry, agents, ensured)
    assert client.log == after


async def test_one_tenants_failure_stops_neither_the_other_nor_the_next_pass(monkeypatch, caplog):
    """Fails if a tenant whose schedule apply raises skips another tenant's schedules,
    stops the pass, is not logged with its ID, or is not retried once the failure clears."""
    store, clock = InMemoryTenantStore(acme(), globex()), Clock()
    registry, _sync = await start_worker(monkeypatch, store, clock)
    agents = seeded_agent_store(acme(), globex())
    client = FailingScheduleClient(fail_prefix=f"{TENANT}:")
    ensured: dict = {}

    with caplog.at_level(logging.ERROR, logger="agentos.schedules"):
        await refresh_schedules_once(client, registry, agents, ensured)

    assert f"tenant_id={TENANT}" in caplog.text
    assert "ConnectionError" in caplog.text
    assert sorted(client.schedules) == sorted(
        [
            ids.retention_schedule_id(GLOBEX),
            ids.creator_access_schedule_id(GLOBEX),
            ids.findings_schedule_id(GLOBEX),
            ids.index_schedule_id(GLOBEX, ids.knowledge_scope(ROOT_B)),
        ]
    )

    client.fail_prefix = None
    await refresh_schedules_once(client, registry, agents, ensured)

    assert sorted(i for i in client.schedules if i.startswith(f"{TENANT}:")) == sorted(
        [
            ids.retention_schedule_id(TENANT),
            ids.creator_access_schedule_id(TENANT),
            ids.findings_schedule_id(TENANT),
            ids.index_schedule_id(TENANT, ids.knowledge_scope(ROOT_A)),
            ids.index_schedule_id(TENANT, ids.knowledge_scope(ROOT_B)),
        ]
    )


async def test_start_up_ensures_every_served_tenants_schedules(monkeypatch):
    """Fails if a worker start-up leaves a served tenant without its nightly schedules."""
    store, clock = InMemoryTenantStore(acme(), globex()), Clock()
    registry, _sync = await start_worker(monkeypatch, store, clock)
    agents = seeded_agent_store(acme(), globex())
    client = FakeScheduleClient()

    await refresh_schedules_once(client, registry, agents, {})

    assert sorted(client.schedules) == sorted(
        [
            ids.retention_schedule_id(TENANT),
            ids.creator_access_schedule_id(TENANT),
            ids.findings_schedule_id(TENANT),
            ids.index_schedule_id(TENANT, ids.knowledge_scope(ROOT_A)),
            ids.index_schedule_id(TENANT, ids.knowledge_scope(ROOT_B)),
            ids.retention_schedule_id(GLOBEX),
            ids.creator_access_schedule_id(GLOBEX),
            ids.findings_schedule_id(GLOBEX),
            ids.index_schedule_id(GLOBEX, ids.knowledge_scope(ROOT_B)),
        ]
    )
    assert all(op == "create" for op, _ in client.log)


async def test_a_reinstalled_tenant_is_re_ensured(monkeypatch):
    """Fails if a disabled tenant's schedules are touched, or a reinstall skips the
    re-ensure because the tenant's scopes did not change while it was away."""
    store, clock = InMemoryTenantStore(acme(), globex()), Clock()
    registry, sync = await start_worker(monkeypatch, store, clock)
    agents = seeded_agent_store(acme(), globex())
    client = FakeScheduleClient()
    ensured: dict = {}
    await refresh_schedules_once(client, registry, agents, ensured)
    before = list(client.log)

    await store.set_enabled(GLOBEX, False)
    clock.advance(6)
    await sync.sync()
    await refresh_schedules_once(client, registry, agents, ensured)
    assert client.log == before

    await store.set_enabled(GLOBEX, True)
    clock.advance(6)
    assert await sync.sync() == [GLOBEX]
    await refresh_schedules_once(client, registry, agents, ensured)

    assert sorted(e for e in client.log[len(before) :] if e[1].startswith(f"{GLOBEX}:")) == sorted(
        [
            ("update", ids.retention_schedule_id(GLOBEX)),
            ("update", ids.creator_access_schedule_id(GLOBEX)),
            ("update", ids.findings_schedule_id(GLOBEX)),
            ("update", ids.index_schedule_id(GLOBEX, ids.knowledge_scope(ROOT_B))),
        ]
    )


async def test_the_slack_directory_runs_at_once_only_for_a_tenant_with_no_names(monkeypatch):
    """Fails if a tenant gets no daily directory schedule or a second one, waits a day for its
    first names after an install or a reinstall, or is listed again at every worker start."""
    registry, _sync = await start_worker(monkeypatch, InMemoryTenantStore(acme()), Clock())
    agents = seeded_agent_store(acme())
    client, directory = FakeScheduleClient(), InMemorySlackDirectoryStore()
    schedule_id = ids.slack_directory_schedule_id(TENANT)

    async def calls_of_a_pass(ensured) -> list[str]:
        before = len(client.log)
        await refresh_schedules_once(client, registry, agents, ensured, directory=directory)
        return [op for op, i in client.log[before:] if i == schedule_id]

    ensured: dict = {}
    installed = [await calls_of_a_pass(ensured), await calls_of_a_pass(ensured)]
    await directory.replace(
        TENANT, "person", [DirectoryEntry("U1", "Ann")], datetime(2026, 11, 20, tzinfo=UTC)
    )
    restarted = await calls_of_a_pass({})
    await directory.delete_tenant(TENANT)  # as an uninstall does
    reinstalled = await calls_of_a_pass({})

    assert installed == [["create", "trigger"], []]
    assert restarted == ["update"]
    assert reinstalled == ["update", "trigger"]


# --- the work agents do by themselves ------------------------------------------------------


def publish_work(agents, tenant, *triggers):
    config = acme() if tenant == TENANT else globex()
    definition = agent_definition(config.agents["it-helper"]) | {"triggers": list(triggers)}
    agents.set_published_unchecked(tenant, "it-helper", definition)


def starts(client, tenant=TENANT) -> list[tuple]:
    """When each schedule of a tenant's triggers fires: the day (Sunday is 0), time and zone."""
    prefix = ids.trigger_schedules_prefix(tenant)
    specs = [s.spec for i, s in client.schedules.items() if i.startswith(prefix)]
    return sorted(
        (c.day_of_week[0].start, c.hour[0].start, c.minute[0].start, spec.time_zone_name)
        for spec in specs
        for c in spec.calendars
    )


async def test_a_schedule_follows_the_published_work(monkeypatch):
    """Fails if work that is published, moved or removed keeps a wrong schedule or gets none, or a pass with nothing new lists or changes any."""
    registry, _sync = await start_worker(monkeypatch, InMemoryTenantStore(acme()), Clock())
    agents, client, ensured = seeded_agent_store(acme()), FakeScheduleClient(), {}
    triggers = TriggerSchedules(True)

    async def after_a_pass():
        before = client.listings
        await refresh_schedules_once(client, registry, agents, ensured, triggers=triggers)
        return starts(client), client.listings - before

    publish_work(agents, TENANT, stored())
    assert await after_a_pass() == ([(1, 9, 0, "Asia/Singapore")], 1)
    assert await after_a_pass() == ([(1, 9, 0, "Asia/Singapore")], 0)
    sunday = MONDAY | {"days": ["sun"], "time": "17:30", "timezone": "Europe/London"}
    publish_work(agents, TENANT, stored(schedule=sunday))
    assert (await after_a_pass())[0] == [(0, 17, 30, "Europe/London")]
    publish_work(agents, TENANT)
    assert (await after_a_pass())[0] == []


async def test_every_tenants_schedules_are_listed_once_in_a_pass(monkeypatch):
    """Fails if a pass lists every schedule again for each tenant or kind."""
    store = InMemoryTenantStore(acme(), globex())
    registry, _sync = await start_worker(monkeypatch, store, Clock())
    agents, client = seeded_agent_store(acme(), globex()), FakeScheduleClient()
    for tenant in (TENANT, GLOBEX):
        publish_work(agents, tenant, stored())
    await refresh_schedules_once(client, registry, agents, {}, triggers=TriggerSchedules(True))
    assert client.listings == 1
    assert len(starts(client)) == len(starts(client, GLOBEX)) == 1


@pytest.mark.parametrize("restarted", [False, True], ids=["same worker", "after a restart"])
@pytest.mark.parametrize("change", ["uninstalled", "setting off"])
async def test_work_that_may_not_run_keeps_no_schedule(monkeypatch, change, restarted):
    """Fails if the schedules of a tenant that uninstalled, or of anyone once the setting is off, go on firing, or somebody else's are deleted."""
    store, clock = InMemoryTenantStore(acme(), globex()), Clock()
    registry, sync = await start_worker(monkeypatch, store, clock)
    agents, client, ensured = seeded_agent_store(acme(), globex()), FakeScheduleClient(), {}
    for tenant in (TENANT, GLOBEX):
        publish_work(agents, tenant, stored())
    triggers = TriggerSchedules(True)
    await refresh_schedules_once(client, registry, agents, ensured, triggers=triggers)
    nightly = {i for i in client.schedules if ids.trigger_schedule_tenant(i) is None}

    if change == "uninstalled":
        await store.set_enabled(GLOBEX, False)
        clock.advance(6)
        await sync.sync()
    if restarted or change == "setting off":
        triggers = TriggerSchedules(change != "setting off")
    await refresh_schedules_once(client, registry, agents, ensured, triggers=triggers)

    assert starts(client, GLOBEX) == []
    assert len(starts(client)) == (0 if change == "setting off" else 1)
    assert nightly <= set(client.schedules)


@pytest.mark.parametrize(
    ("failing", "made"),
    [
        (ids.trigger_schedules_prefix(TENANT), ids.retention_schedule_id(TENANT)),
        (ids.retention_schedule_id(TENANT), ids.trigger_schedules_prefix(TENANT)),
    ],
    ids=["triggers fail", "nightly runs fail"],
)
async def test_one_kind_of_schedule_that_fails_does_not_hold_back_another(
    monkeypatch, failing, made
):
    """Fails if a failure to make nightly schedules stops the agents' own work, or the other way round, or what failed is not made by the next pass."""
    registry, _sync = await start_worker(monkeypatch, InMemoryTenantStore(acme()), Clock())
    agents, ensured = seeded_agent_store(acme()), {}
    publish_work(agents, TENANT, stored())
    client, triggers = FailingScheduleClient(fail_prefix=failing), TriggerSchedules(True)

    async def there():
        await refresh_schedules_once(client, registry, agents, ensured, triggers=triggers)
        return {p for p in (failing, made) if any(i.startswith(p) for i in client.schedules)}

    assert await there() == {made}
    client.fail_prefix = None
    assert await there() == {failing, made}
