"""The daily run that stores a workspace's people, channels and user groups by name."""

from datetime import UTC, datetime, timedelta

import pytest
from google.protobuf.json_format import MessageToDict
from temporalio.converter import DataConverter
from temporalio.worker import Worker

from agentos import ids
from agentos.config import TASK_QUEUE
from agentos.slack_client import FakeSlack, SlackLookupError, SlackUser
from agentos.slack_directory import (
    KINDS,
    DirectoryCounts,
    DirectoryEntry,
    InMemorySlackDirectoryStore,
    SlackDirectoryActivities,
)
from agentos.tenants import TenantRegistry, runtime_for
from agentos.workflows.slack_directory import SlackDirectoryWorkflow
from tests.conftest import TEAM, TENANT

NOW = datetime(2026, 11, 20, 6, 0, tzinfo=UTC)
YESTERDAY = NOW - timedelta(days=1)


def workspace() -> FakeSlack:
    slack = FakeSlack(channels={"C_DEAL": "deal-falcon"})
    slack.private_channels = {"C_DEAL"}
    slack.unjoined_channels = {"C_ALL": "everyone"}
    slack.group_names = {"S_IT": "IT team"}
    people = [
        SlackUser("U_ANN", TEAM, display_name="Ann Example"),
        SlackUser("U_GUEST", TEAM, is_ultra_restricted=True, display_name="Gus Guest"),
        SlackUser("U_LEFT", TEAM, deleted=True, display_name="Lee Left"),
        SlackUser("U_BOT", TEAM, is_bot=True, display_name="Botty"),
        SlackUser("U_PARTNER", "T_PARTNER", display_name="Pat Partner"),
        SlackUser("USLACKBOT", TEAM, display_name="Slackbot"),
    ]
    slack.users = {u.id: u for u in people}
    return slack


async def run_once(scope, registry, store) -> DirectoryCounts:
    acts = SlackDirectoryActivities(registry, store, clock=lambda: NOW)
    async with Worker(
        scope.client,
        task_queue=scope.task_queue,
        workflows=[SlackDirectoryWorkflow],
        activities=acts.all(),
    ):
        return await scope.client.execute_workflow(
            SlackDirectoryWorkflow.run,
            TENANT,
            id=ids.slack_directory_workflow_id(TENANT),
            task_queue=TASK_QUEUE,
        )


async def stored(store) -> dict[str, list[DirectoryEntry]]:
    return {kind: await store.search(TENANT, kind, "", None, 99, {"C_DEAL"}) for kind in KINDS}


async def yesterdays_store() -> InMemorySlackDirectoryStore:
    store = InMemorySlackDirectoryStore()
    for kind in KINDS:
        await store.replace(TENANT, kind, [DirectoryEntry(f"OLD_{kind}", "Old name")], YESTERDAY)
    return store


ANN = DirectoryEntry("U_ANN", "Ann Example")
GUS = DirectoryEntry("U_GUEST", "Gus Guest", is_guest=True)
DEAL = DirectoryEntry("C_DEAL", "deal-falcon", is_private=True)
ALL = DirectoryEntry("C_ALL", "everyone")
IT = DirectoryEntry("S_IT", "IT team")
OLD_CHANNEL = DirectoryEntry("OLD_channel", "Old name")


@pytest.mark.parametrize(
    "case, channels, counts",
    [
        ("complete", [DEAL, ALL], DirectoryCounts(2, 2, 1, removed=3)),
        ("refused", [OLD_CHANNEL], DirectoryCounts(2, 0, 1, removed=2, failed=1)),
        ("rate limited", [OLD_CHANNEL], DirectoryCounts(2, 0, 1, removed=2, failed=1)),
    ],
)
async def test_only_a_complete_listing_removes_what_it_did_not_return(
    temporal_scope, agents, case, channels, counts
):
    """Fails if a complete listing keeps a row it did not return, a failed one removes a row or
    stops the other kinds, a guest is not marked, or a bot, a
    deactivated person or a person of another workspace is stored."""
    slack, store = workspace(), await yesterdays_store()
    if case != "complete":
        limited = SlackLookupError("ratelimited", transient=True, retry_after=30.0)
        slack.fail_channel_listing(
            limited if case == "rate limited" else SlackLookupError("missing_scope")
        )

    result = await run_once(
        temporal_scope, TenantRegistry({TENANT: runtime_for(agents, slack)}), store
    )

    assert result == counts
    assert await stored(store) == {"person": [ANN, GUS], "channel": channels, "group": [IT]}


async def test_a_listing_with_no_people_removes_nobody(temporal_scope, agents):
    """Fails if an empty people listing is taken as a workspace everyone has left."""
    store = await yesterdays_store()
    registry = TenantRegistry({TENANT: runtime_for(agents, FakeSlack())})

    result = await run_once(temporal_scope, registry, store)

    assert result.failed == 1
    assert [e.slack_id for e in (await stored(store))["person"]] == ["OLD_person"]


async def test_a_run_for_a_disabled_tenant_leaves_no_names(temporal_scope):
    """Fails if names written back during an uninstall outlive the tenant's next daily run."""
    store, registry = await yesterdays_store(), TenantRegistry({})
    registry.set_disabled({TENANT})

    assert await run_once(temporal_scope, registry, store) == DirectoryCounts()

    assert await store.is_empty(TENANT)


class RefusingGroups(InMemorySlackDirectoryStore):
    """The database refuses the group rows and quotes the row, as Postgres does."""

    async def replace(self, tenant_id, kind, entries, seen_at):
        if kind == "group":
            raise RuntimeError("Failing row contains (acme, group, S_IT, IT team)")
        return await super().replace(tenant_id, kind, entries, seen_at)


async def test_the_runs_history_carries_kinds_and_counts_only(temporal_scope, agents):
    """Fails if a name reaches Temporal history, in an activity's result or a failure's text."""
    registry = TenantRegistry({TENANT: runtime_for(agents, workspace())})
    result = await run_once(temporal_scope, registry, RefusingGroups())
    assert result == DirectoryCounts(people=2, channels=2, failed=1)

    handle = temporal_scope.client.get_workflow_handle(ids.slack_directory_workflow_id(TENANT))
    values, failures = [], []
    for event in (await handle.fetch_history()).events:
        scheduled = event.activity_task_scheduled_event_attributes
        done = event.activity_task_completed_event_attributes
        for payloads in (scheduled.input.payloads, done.result.payloads):
            if payloads:
                values.append(await DataConverter.default.decode(payloads))
        if event.HasField("activity_task_failed_event_attributes"):
            failures.append(MessageToDict(event.activity_task_failed_event_attributes.failure))
    assert values == [
        [TENANT, "person"],
        [{"seen": 2, "removed": 0}],
        [TENANT, "channel"],
        [{"seen": 2, "removed": 0}],
        [TENANT, "group"],
    ]
    assert [f["message"] for f in failures] == ["slack directory not refreshed"]
    assert "cause" not in failures[0] and "IT team" not in str(failures)
