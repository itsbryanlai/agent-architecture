"""What a tenant's Google connections share: the accounts, their addresses and their sign-ins.

A tenant connects Google Drive and Google Calendar separately, one row each. Both rows name
either the service account the deployment created for the tenant, which is the same one for
both, or a Google user of the customer's own that an admin signed in as.

Google ends every sign-in of a user when one of them is revoked. ``GoogleAddressStore`` says
which tenant holds a user's address, whichever connection uses it, and
``revoke_unless_held`` is the only place that decides to revoke: under a lock on the
address, and only when no tenant holds it.

Locks are taken in one order: a sign-in holds the tenant's lock, then the address's; a revoke
holds only the address's, after the change that led to it has committed.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from psycopg.errors import UniqueViolation
from psycopg_pool import AsyncConnectionPool

from agentos.config import ConfigError
from agentos.connectors.google_iam import CALENDAR_CONNECTOR, DRIVE_CONNECTOR, GoogleError
from agentos.credentials import GOOGLE_CALENDAR_USER, GOOGLE_USER
from agentos.drive_connections import (
    USER,
    DriveConnectionStore,
    InMemoryDriveConnectionStore,
    PostgresDriveConnectionStore,
)
from agentos.stores import joined_transaction

if TYPE_CHECKING:
    from agentos.connectors.google_iam import GoogleAccounts
    from agentos.credentials import TenantCredentials

log = logging.getLogger("agentos.google_connections")


class InMemoryCalendarConnectionStore(InMemoryDriveConnectionStore):
    """The tenant's Google Calendar connection, with the same rows as Drive's."""


class PostgresCalendarConnectionStore(PostgresDriveConnectionStore):
    """The tenant's Google Calendar connection, with the same rows as Drive's."""

    _table = "calendar_connections"
    _email = "email"


@dataclass(frozen=True)
class GoogleService:
    """One Google connection a tenant can have: its rows and the kind of its credential."""

    connector: str
    label: str
    connections: DriveConnectionStore
    credential: str


def google_services(
    drive: DriveConnectionStore | None, calendar: DriveConnectionStore | None
) -> dict[str, GoogleService]:
    """The Google connections this process has stores for, by connector name."""
    services = (
        (DRIVE_CONNECTOR, "Google Drive", drive, GOOGLE_USER),
        (CALENDAR_CONNECTOR, "Google Calendar", calendar, GOOGLE_CALENDAR_USER),
    )
    return {
        name: GoogleService(name, label, store, credential)
        for name, label, store, credential in services
        if store is not None
    }


# --- who holds a user's address --------------------------------------------------------


class GoogleAddressStore(Protocol):
    def hold(self, address: str, conn: Any = None) -> AbstractAsyncContextManager[Any]:
        """Lock the address, whoever holds it, and yield the connection to work on. With
        ``conn`` (a unit of work's) the lock lasts until that transaction ends."""
        ...

    async def tenant_for(self, address: str, conn: Any = None) -> str | None:
        """The tenant that holds the address, or None. The one read across tenants: it returns
        the tenant ID and nothing else."""
        ...

    async def keep(self, tenant_id: str, addresses: Iterable[str], conn: Any = None) -> None:
        """Make ``addresses`` the ones the tenant holds. One another tenant holds raises
        ``UniqueViolation``."""
        ...


class InMemoryGoogleAddressStore:
    def __init__(self) -> None:
        self._rows: dict[str, str] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    def snapshot(self) -> dict[str, str]:
        """The rows as they are now, for ``InMemoryUnitOfWork``."""
        return dict(self._rows)

    def restore(self, state: dict[str, str]) -> None:
        self._rows = dict(state)

    @asynccontextmanager
    async def hold(self, address: str, conn: Any = None) -> AsyncIterator[Any]:
        async with self._locks.setdefault(address.lower(), asyncio.Lock()):
            yield conn

    async def tenant_for(self, address: str, conn: Any = None) -> str | None:
        return self._rows.get(address.lower())

    async def keep(self, tenant_id: str, addresses: Iterable[str], conn: Any = None) -> None:
        wanted = {a.lower() for a in addresses}
        if any(self._rows.get(a, tenant_id) != tenant_id for a in wanted):
            raise UniqueViolation("another tenant holds the address")
        others = {a: t for a, t in self._rows.items() if t != tenant_id}
        self._rows = others | dict.fromkeys(wanted, tenant_id)


class PostgresGoogleAddressStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    @asynccontextmanager
    async def hold(self, address: str, conn: Any = None) -> AsyncIterator[Any]:
        if conn is None:
            async with self._pool.connection() as db, db.transaction(), self.hold(address, db):
                yield db
            return
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"google-user:{address.lower()}",),
        )
        yield conn

    async def tenant_for(self, address: str, conn: Any = None) -> str | None:
        # The directory function reads across tenants, which row security forbids otherwise.
        if conn is None:
            async with self._pool.connection() as db:
                return await self.tenant_for(address, db)
        cur = await conn.execute("SELECT google_user_tenant(%s)", (address,))
        return (await cur.fetchone())[0]

    async def keep(self, tenant_id: str, addresses: Iterable[str], conn: Any = None) -> None:
        wanted = sorted({a.lower() for a in addresses})
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await db.execute(
                "DELETE FROM google_user_addresses WHERE tenant_id = %s AND address <> ALL(%s)",
                (tenant_id, wanted),
            )
            await db.execute(
                "INSERT INTO google_user_addresses (address, tenant_id) "
                "SELECT wanted, %s FROM unnest(%s::text[]) AS wanted WHERE NOT EXISTS "
                "(SELECT 1 FROM google_user_addresses WHERE address = wanted AND tenant_id = %s)",
                (tenant_id, wanted, tenant_id),
            )


async def keep_addresses_in_use(
    addresses: GoogleAddressStore,
    services: dict[str, GoogleService],
    tenant_id: str,
    conn: Any,
) -> None:
    """Make the tenant hold the addresses its connections name now, in their unit of work."""
    rows = [await s.connections.get(tenant_id, conn=conn) for s in services.values()]
    used = [r.service_account_email for r in rows if r is not None and r.kind == USER]
    await addresses.keep(tenant_id, used, conn)


async def revoke_unless_held(
    addresses: GoogleAddressStore, google: GoogleAccounts, address: str, refresh_token: str
) -> None:
    """End the user's sign-ins at Google, unless some tenant holds the address.

    Called after the change that let go of the address has committed. The address stays
    locked while Google is asked, so a sign-in as the same user waits and then finds out that
    its token has ended. A failure is logged and never raised: the change stands.
    """
    try:
        async with addresses.hold(address) as conn:
            if await addresses.tenant_for(address, conn) is None:
                await google.revoke_user(address, refresh_token)
    except Exception as err:  # noqa: BLE001 - the change stands even if Google refuses
        log.warning("google sign-in not revoked error_type=%s", type(err).__name__)


# --- the stored sign-ins ---------------------------------------------------------------


async def stored_sign_in(
    credentials: TenantCredentials, tenant_id: str, service: GoogleService
) -> str | None:
    """The connection's refresh token, or None when there is none or it cannot be read (its
    key is gone), for a caller that only wants to revoke or compare it."""
    try:
        return await credentials.google_user_token(tenant_id, service.credential)
    except ConfigError:
        return None


def user_refresh_tokens(
    addresses: GoogleAddressStore,
    services: dict[str, GoogleService],
    credentials: TenantCredentials,
) -> Callable[[str, str], Awaitable[str | None]]:
    """The lookup ``RealGoogleAccounts.use_user_tokens`` takes: a connector and a user's address
    to the refresh token stored for that connection, or None when the connector is not
    connected as that user or has no stored token (the caller refuses both). The tenant comes
    from the address, never from the caller."""

    async def refresh_token_for(connector: str, address: str) -> str | None:
        service = services.get(connector)
        tenant_id = await addresses.tenant_for(address)
        if service is None or tenant_id is None:
            return None
        row = await service.connections.get(tenant_id)
        if row is None or row.kind != USER or row.service_account_email.lower() != address.lower():
            return None
        try:
            return await credentials.google_user_token(tenant_id, service.credential)
        except ConfigError as err:
            # The stored sign-in cannot be decrypted now (a key not loaded yet): not a
            # lost sign-in, so not a request to sign in again.
            raise GoogleError("unavailable") from err

    return refresh_token_for
