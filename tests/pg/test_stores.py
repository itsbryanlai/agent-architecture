"""Every Postgres store, through its public methods, against the real schema.

Each test drives one store far enough that every statement it holds runs once, including
its ON CONFLICT and paging clauses, and asserts what a caller would see.
"""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from notion_client.errors import APIResponseError
from psycopg import errors

from agentos.audience_pauses import PostgresPauseStore
from agentos.audit import PostgresAuditStore
from agentos.connector_health import (
    BROKEN,
    ConnectorHealth,
    ConnectorHealthChecker,
    PostgresConnectorHealthStore,
)
from agentos.credentials import PostgresCredentialStore
from agentos.drive_connections import SERVICE_ACCOUNT, USER, PostgresDriveConnectionStore
from agentos.knowledge.store import PostgresKnowledgeStore
from agentos.members import PostgresMemberStore
from agentos.models import AuditEvent
from agentos.sessions import PostgresSessionStore
from agentos.slack_client import FakeSlack
from agentos.stores import (
    PostgresExternalWriteStore,
    PostgresIdempotencyStore,
    tenant_transaction,
)
from agentos.switches import PostgresSwitchStore
from agentos.unit_of_work import PostgresUnitOfWork
from tests.pg.conftest import TestDatabase

NOW = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)


def unit_vector(position: int) -> list[float]:
    return [1.0 if i == position else 0.0 for i in range(1024)]


async def test_scope_health_counts_each_run_once_and_clears(pool, tenant: str, other_tenant: str):
    """Fails if one run counts twice, a new run does not count, notification is lost, clearing misses, or tenants share a row."""
    store = PostgresKnowledgeStore(pool)

    first = await store.record_scope_gone(tenant, "s", "run-1")
    again = await store.record_scope_gone(tenant, "s", "run-1")
    second = await store.record_scope_gone(tenant, "s", "run-2")
    assert (first.consecutive_gone, again.consecutive_gone, second.consecutive_gone) == (1, 1, 2)
    assert second.notified_at is None
    await store.mark_scope_notified(tenant, "s")
    assert (await store.record_scope_gone(tenant, "s", "run-2")).notified_at is not None
    assert (await store.record_scope_gone(other_tenant, "s", "run-1")).consecutive_gone == 1

    await store.clear_scope_health(tenant, "s")

    assert (await store.record_scope_gone(tenant, "s", "run-3")).consecutive_gone == 1
    assert (await store.record_scope_gone(other_tenant, "s", "run-1")).consecutive_gone == 1


def audit_event(tenant: str, key: str, **fields) -> AuditEvent:
    base = {
        "tenant_id": tenant,
        "event_key": key,
        "kind": "answer",
        "agent_id": "aa",
        "agent_version": 1,
        "requester_user_id": "u",
        "identity": "agent:aa",
    }
    return AuditEvent(**(base | fields))


async def test_audit_log_refuses_a_kind_the_table_does_not_list(pool, tenant: str):
    """Fails if the foreign key lets an unknown kind in, or needs a privilege the app role lacks."""
    with pytest.raises(errors.ForeignKeyViolation):
        async with tenant_transaction(pool, tenant) as conn:
            await conn.execute(
                "INSERT INTO audit_events (tenant_id, event_key, kind, agent_id, agent_version, "
                "requester_user_id, identity, outcome) "
                "VALUES (%s, 'x', 'not_a_kind', 'aa', 1, 'u', 'agent:aa', 'ok')",
                (tenant,),
            )


async def test_sessions_expire_and_creating_one_clears_the_expired(
    db: TestDatabase, pool, tenant: str
):
    """Fails if an expired session is accepted, or expired rows pile up."""
    store = PostgresSessionStore(pool)
    old = await store.create(tenant, "U1", NOW, lifetime=timedelta(hours=1))
    assert (await store.get(tenant, old.token, NOW)).user_id == "U1"
    assert await store.get(tenant, old.token, NOW + timedelta(hours=2)) is None
    fresh = await store.create(tenant, "U2", NOW + timedelta(hours=2))
    with db.owner() as conn:
        rows = conn.execute("SELECT * FROM sessions WHERE tenant_id = %s", (tenant,)).fetchall()
        assert len(rows) == 1
        stored = [str(v) for v in rows[0]]
        assert fresh.token not in stored  # only the hash of the token is stored
        assert hashlib.sha256(fresh.token.encode()).hexdigest() in stored
    assert await store.get(tenant, "wrong", NOW) is None
    await store.delete(tenant, fresh.token)
    assert await store.get(tenant, fresh.token, NOW + timedelta(hours=2)) is None


async def test_external_writes_are_per_tenant_and_a_done_result_never_changes(
    pool, tenant: str, other_tenant: str
):
    """Fails if another tenant sees or claims the row, or a done row's result is rewritten."""
    store = PostgresExternalWriteStore(pool)
    claim = await store.claim(tenant, "k", 60)
    await store.complete(tenant, "k", claim.token, "ref")

    assert await store.result(other_tenant, "k") is None
    assert (await store.claim(other_tenant, "k", 60)).status == "claimed"
    async with tenant_transaction(pool, tenant) as conn:
        cur = await conn.execute(
            "UPDATE external_writes SET result_ref = 'x' WHERE idem_key = 'k' "
            "AND lease_token = %s AND state <> 'done'",
            (claim.token,),
        )
        assert cur.rowcount == 0
    assert await store.result(tenant, "k") == "ref"


async def test_external_writes_refuse_delete_and_a_row_for_another_tenant(
    pool, tenant: str, other_tenant: str
):
    """Fails if the app role may delete a row or write one under a tenant it is not set to."""
    store = PostgresExternalWriteStore(pool)
    await store.claim(tenant, "k", 60)
    with pytest.raises(errors.InsufficientPrivilege):
        async with tenant_transaction(pool, tenant) as conn:
            await conn.execute("DELETE FROM external_writes")
    with pytest.raises(errors.InsufficientPrivilege):
        async with tenant_transaction(pool, tenant) as conn:
            await conn.execute(
                "INSERT INTO external_writes (tenant_id, idem_key, state, lease_until, lease_token) "
                "VALUES (%s, 'x', 'claimed', now(), 't')",
                (other_tenant,),
            )


async def test_a_switch_for_an_agent_needs_a_target_and_a_pause_needs_a_known_reason(
    pool, tenant: str
):
    """Fails if the table accepts an agent switch with no agent, or a pause with an unknown reason."""
    with pytest.raises(errors.CheckViolation):
        await PostgresSwitchStore(pool).switch_off(tenant, "agent", "", "u", NOW)
    with pytest.raises(errors.CheckViolation):
        await PostgresPauseStore(pool).open_pause(tenant, "aa", "C1", "someone_asked", NOW)


@pytest.mark.parametrize("case", ["legacy row", "unknown kind", "same address, two tenants"])
async def test_the_drive_connections_kind_column_defaults_and_refuses(
    pool, tenant: str, other_tenant: str, case: str
):
    """Fails if a row inserted without a kind (as every row before migration 043) reads as
    anything but a service account, the database accepts a kind outside the two, or two
    tenants may both connect the same agent user."""
    store = PostgresDriveConnectionStore(pool)
    at = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    if case == "legacy row":
        async with tenant_transaction(pool, tenant) as conn:
            await conn.execute(
                "INSERT INTO drive_connections "
                "(tenant_id, service_account_email, status, connected_at) "
                "VALUES (%s, 'ag-x@test-project.iam.gserviceaccount.com', 'connected', now())",
                (tenant,),
            )
        assert (await store.get(tenant)).kind == SERVICE_ACCOUNT
    elif case == "unknown kind":
        await store.connect(tenant, "a@acme.test", at)
        with pytest.raises(errors.CheckViolation):
            async with tenant_transaction(pool, tenant) as conn:
                await conn.execute("UPDATE drive_connections SET kind = 'robot'")
    else:
        await store.connect(tenant, "shared-user@acme.test", at, kind=USER)
        with pytest.raises(errors.UniqueViolation):
            await store.connect(other_tenant, "SHARED-user@acme.test", at, kind=USER)


@pytest.mark.parametrize("kind", ["google-user", "googleuser", "notion_creator:lower"])
async def test_the_database_refuses_a_credential_kind_the_code_does_not_store(
    pool, tenant: str, kind: str
):
    """Fails if migration 043 widened the credential kind check beyond the one new kind."""
    with pytest.raises(errors.CheckViolation):
        await PostgresCredentialStore(pool).put(tenant, kind, b"\x01x", 1)


async def test_overlapping_connector_breaks_make_one_transition_in_postgres(pool, tenant: str):
    """Fails if the connector_health audit kind is refused by the audit table (the whole
    transition rolls back), or two checks that find the same break overlap and write two
    audit rows or tell the admin twice."""
    ticks = iter(range(1, 100))
    slack = FakeSlack()

    async def slack_for(tenant_id):
        return slack

    async def admins_for(tenant_id):
        return ("U_ADMIN",)

    checker = ConnectorHealthChecker(
        PostgresConnectorHealthStore(pool),
        PostgresAuditStore(pool),
        PostgresIdempotencyStore(pool),
        PostgresMemberStore(pool),
        slack_for=slack_for,
        admins_for=admins_for,
        uow=PostgresUnitOfWork(pool),
        clock=lambda: NOW + timedelta(seconds=next(ticks)),
    )
    lost = APIResponseError("unauthorized", 401, "unauthorized", httpx.Headers(), "", None, None)

    await asyncio.gather(*(checker.note_error(tenant, "notion", lost) for _ in range(4)))
    await checker.mark_healthy(tenant, "notion")  # settle: a later observable transition

    events = [
        e for e in await PostgresAuditStore(pool).list(tenant) if e.kind == "connector_health"
    ]
    assert sorted((e.tool, e.target) for e in events) == [
        ("broken", "notion"),
        ("healthy", "notion"),
    ]
    texts = [kw["text"] for name, kw in slack.calls if name == "post_message"]
    assert sum("no longer accepts" in t for t in texts) == 1
    assert sum("connected again" in t for t in texts) == 1


async def test_two_overlapping_connector_health_records_report_one_transition(pool, tenant: str):
    """Fails if two checks that record the same break at once both report a transition (two
    audit rows and two notices follow)."""
    store = PostgresConnectorHealthStore(pool)
    rows = [
        ConnectorHealth(tenant, "drive", BROKEN, "sign_in_lost", NOW + timedelta(seconds=n), NOW)
        for n in range(1, 5)
    ]

    changed = await asyncio.gather(*(store.record(row) for row in rows))

    assert sorted(changed) == [False, False, False, True]
