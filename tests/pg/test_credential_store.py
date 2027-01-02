"""The credential store, one contract run against the in-memory twin and the Postgres store."""

from __future__ import annotations

import pytest

from agentos import ids
from agentos.credentials import (
    GOOGLE_CALENDAR_USER,
    GOOGLE_USER,
    NOTION,
    SLACK_BOT,
    InMemoryCredentialStore,
    PostgresCredentialStore,
)


@pytest.fixture
def store(store_pool):
    return InMemoryCredentialStore() if store_pool is None else PostgresCredentialStore(store_pool)


@pytest.mark.parametrize(
    "kind",
    [
        SLACK_BOT,
        NOTION,
        GOOGLE_USER,
        GOOGLE_CALENDAR_USER,
        ids.notion_creator_kind("U_CREATOR"),
        ids.connector_credential_kind("custom:ab12cd34ef"),
    ],
    ids=[
        "slack_bot",
        "notion",
        "google_user",
        "google_calendar_user",
        "notion_creator",
        "connector",
    ],
)
async def test_a_credential_round_trips_and_a_reinstall_replaces_it(store, tenant: str, kind: str):
    """Fails if a stored credential does not read back, a second put keeps the old value, or
    the database refuses a kind the code stores."""
    assert await store.get(tenant, kind) is None

    await store.put(tenant, kind, b"\x01first", 1)
    row = await store.get(tenant, kind)
    assert (row.tenant_id, row.kind, row.ciphertext, row.key_version) == (
        tenant,
        kind,
        b"\x01first",
        1,
    )

    await store.put(tenant, kind, b"\x02second", 2)
    row = await store.get(tenant, kind)
    assert (row.ciphertext, row.key_version) == (b"\x02second", 2)


async def test_another_tenants_credential_is_invisible(store, tenant: str, other_tenant: str):
    """Fails if a tenant can read a credential stored for another tenant."""
    await store.put(other_tenant, SLACK_BOT, b"\x01secret", 1)

    assert await store.get(tenant, SLACK_BOT) is None


async def test_delete_removes_only_the_named_credential(store, tenant: str):
    """Fails if a delete keeps the row, removes another kind's row, or reports a second
    delete of the same row as a change."""
    await store.put(tenant, NOTION, b"\x01notion", 1)
    await store.put(tenant, SLACK_BOT, b"\x01slack", 1)

    assert await store.delete(tenant, NOTION) is True

    assert await store.get(tenant, NOTION) is None
    assert (await store.get(tenant, SLACK_BOT)).ciphertext == b"\x01slack"
    assert await store.delete(tenant, NOTION) is False


@pytest.mark.parametrize("meanwhile", ["nothing", "replaced", "deleted"])
async def test_a_replacement_lands_only_over_the_credential_it_is_for(
    store, tenant: str, meanwhile: str
):
    """Fails if a renewed sign-in overwrites a newer one, or brings back a deleted one."""
    await store.put(tenant, NOTION, b"\x01used", 1)
    if meanwhile == "replaced":
        await store.put(tenant, NOTION, b"\x02newer", 1)
    if meanwhile == "deleted":
        await store.delete(tenant, NOTION)

    landed = await store.replace(tenant, NOTION, b"\x01used", b"\x03renewed", 2)

    taken = await store.take(tenant, NOTION)
    assert (landed, taken and (taken.ciphertext, taken.key_version)) == {
        "nothing": (True, (b"\x03renewed", 2)),
        "replaced": (False, (b"\x02newer", 1)),
        "deleted": (False, None),
    }[meanwhile]
    assert await store.get(tenant, NOTION) is None
