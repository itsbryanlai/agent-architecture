"""Per-tenant connector credentials, encrypted in the database with the tenant's payload key.

One row per tenant and kind (``slack_bot`` and ``notion``). The value is stored as
nonce || AES-256-GCM under the tenant's key version, with the tenant ID as associated
data — the same cipher the Temporal payloads and the Notion webhook token use — so a
credential stored for one tenant does not decrypt for another. The credential itself
never appears in a log, an error or a ``repr``.

``TenantCredentials.slack_bot_token`` and ``notion_token`` are the resolvers every process
reads a tenant's connector tokens through: the credential row first, and when no row
exists the environment variable the tenant's settings name (a local single-tenant run
keeps working unchanged). Slack needs a token, so no row and no variable is a
``ConfigError``; a tenant without a Notion token is served Slack-only, so its resolver
returns None then. A key the store has not loaded triggers one refresh before refusing,
so a tenant installed seconds ago is served without a restart. A row that cannot be
decrypted is a ``ConfigError`` naming the tenant and the key version, never a value: the
caller reports it and tries again on its next pass, rather than silently falling back to
another token.

A reinstall or a Notion reconnect replaces the row (``put`` upserts); Disconnect removes
the Notion row (``delete``). A creator who consents at the picker keeps their own Notion
sign-in as kind ``notion_creator:<Slack user ID>`` (``ids.notion_creator_kind``), one row
per tenant and creator; a consented pick replaces it and revoking consent deletes it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from cryptography.exceptions import InvalidTag
from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.config import AgentsConfig, ConfigError, read_secret
from agentos.crypto_keys import KeyStore, TenantKeyError
from agentos.payload_codec import decrypt_for_tenant, encrypt_for_tenant, encrypt_with_tenant_key
from agentos.stores import joined_transaction, tenant_transaction
from agentos.tenants import require_tenant_secret

SLACK_BOT = "slack_bot"
NOTION = "notion"
# The agent's own Google user (D-53): the OAuth refresh token an admin signed in with.
GOOGLE_USER = "google_user"
# The same for its calendar: a sign-in of its own, with the calendar scopes only.
GOOGLE_CALENDAR_USER = "google_calendar_user"
NOTION_CREATOR_PREFIX = "notion_creator:"
# The user-ID class of the kind CHECK (migration 038): a Slack user ID, upper-case
# letters, digits and underscores, 1 to 64 of them. The store boundary refuses an ID
# outside it, so the row never reaches the database's CHECK as a raw error.
CREATOR_USER_ID_PATTERN = re.compile(r"[A-Z0-9_]{1,64}")


@dataclass(frozen=True)
class Credential:
    """One tenant's stored credential: ciphertext, never the value itself."""

    tenant_id: str
    kind: str
    ciphertext: bytes
    key_version: int
    updated_at: datetime | None = None


class CredentialStore(Protocol):
    async def get(self, tenant_id: str, kind: str) -> Credential | None:
        """The tenant's row for this kind, or None."""
        ...

    async def put(
        self, tenant_id: str, kind: str, ciphertext: bytes, key_version: int, conn: Any = None
    ) -> None:
        """Store the credential, replacing any row the tenant already has for this kind.

        ``conn`` is the connection of a unit of work (``unit_of_work.py``): the call then
        joins that transaction instead of opening its own.
        """
        ...

    async def delete(self, tenant_id: str, kind: str, conn: Any = None) -> bool:
        """Remove the tenant's row for this kind. False when there was none."""
        ...


class InMemoryCredentialStore:
    """The same behaviour as Postgres, minus the database: one row per tenant and kind."""

    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], Credential] = {}
        self._tick = datetime(2026, 1, 1, tzinfo=UTC)

    def snapshot(self) -> dict[tuple[str, str], Credential]:
        """The rows as they are now, for ``InMemoryUnitOfWork``."""
        return dict(self._rows)

    def restore(self, state: dict[tuple[str, str], Credential]) -> None:
        self._rows = dict(state)

    async def get(self, tenant_id: str, kind: str) -> Credential | None:
        return self._rows.get((tenant_id, kind))

    async def put(
        self, tenant_id: str, kind: str, ciphertext: bytes, key_version: int, conn: Any = None
    ) -> None:
        self._tick += timedelta(microseconds=1)
        self._rows[(tenant_id, kind)] = Credential(
            tenant_id, kind, ciphertext, key_version, self._tick
        )

    async def delete(self, tenant_id: str, kind: str, conn: Any = None) -> bool:
        return self._rows.pop((tenant_id, kind), None) is not None


_COLUMNS = "tenant_id, kind, ciphertext, key_version, updated_at"


class PostgresCredentialStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def get(self, tenant_id: str, kind: str) -> Credential | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM tenant_credentials WHERE tenant_id = %s AND kind = %s",
                (tenant_id, kind),
            )
            row = await cur.fetchone()
        return None if row is None else Credential(*row)

    async def put(
        self, tenant_id: str, kind: str, ciphertext: bytes, key_version: int, conn: Any = None
    ) -> None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await db.execute(
                "INSERT INTO tenant_credentials (tenant_id, kind, ciphertext, key_version) "
                "VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (tenant_id, kind) DO UPDATE SET "
                "ciphertext = EXCLUDED.ciphertext, key_version = EXCLUDED.key_version, "
                "updated_at = now()",
                (tenant_id, kind, ciphertext, key_version),
            )

    async def delete(self, tenant_id: str, kind: str, conn: Any = None) -> bool:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                "DELETE FROM tenant_credentials WHERE tenant_id = %s AND kind = %s "
                "RETURNING tenant_id",
                (tenant_id, kind),
            )
            return await cur.fetchone() is not None


class TenantCredentials:
    """Store a tenant's credentials encrypted, and resolve its Slack and Notion tokens.

    The row is read afresh on every resolve; only the decryption is cached, keyed by the
    exact ciphertext and version it came from, so a replaced credential is never served
    from the cache.
    """

    def __init__(self, store: CredentialStore, keys: KeyStore):
        self._store = store
        self._keys = keys
        self._cache: dict[tuple[str, str], tuple[tuple[int, bytes], str]] = {}

    def snapshot(self) -> Any:
        """The store's rows as they are now, for ``InMemoryUnitOfWork``."""
        return self._store.snapshot()

    def restore(self, state: Any) -> None:
        self._store.restore(state)

    async def store_secret(
        self,
        tenant_id: str,
        kind: str,
        value: str,
        key_version: int,
        key: bytes,
        conn: Any = None,
    ) -> None:
        """Encrypt ``value`` under the key the caller holds and store it for the tenant.

        The install passes the key it just created inside the same unit of work, so the
        credential commits with the tenant row and the audit event. The value is never
        logged.
        """
        blob = encrypt_with_tenant_key(tenant_id, key, value.encode())
        await self._store.put(tenant_id, kind, blob, key_version, conn=conn)

    async def store_with_current_key(
        self, tenant_id: str, kind: str, value: str, conn: Any = None
    ) -> None:
        """Encrypt ``value`` under the tenant's newest loaded key and store it.

        For a credential whose tenant already has a key (Connect Notion): a key the
        store has not loaded triggers one refresh before refusing, as the webhook
        handshake does. The value is never logged.
        """
        try:
            blob, version = encrypt_for_tenant(self._keys, tenant_id, value.encode())
        except TenantKeyError:
            await self._keys.refresh()
            blob, version = encrypt_for_tenant(self._keys, tenant_id, value.encode())
        await self._store.put(tenant_id, kind, blob, version, conn=conn)

    async def delete(self, tenant_id: str, kind: str, conn: Any = None) -> bool:
        """Remove the tenant's credential and its cached decryption. False when none."""
        self._cache.pop((tenant_id, kind), None)
        return await self._store.delete(tenant_id, kind, conn=conn)

    def forget(self, tenant_id: str) -> None:
        """Drop the tenant's cached decryptions, as when a sync stops serving the tenant.

        The rows themselves stay; the next resolve reads them and decrypts again.
        """
        for kind in (SLACK_BOT, NOTION, GOOGLE_USER, GOOGLE_CALENDAR_USER):
            self._cache.pop((tenant_id, kind), None)
        for key in [
            k for k in self._cache if k[0] == tenant_id and k[1].startswith(NOTION_CREATOR_PREFIX)
        ]:
            del self._cache[key]

    async def slack_bot_token(self, config: AgentsConfig) -> str:
        """The tenant's Slack bot token: the credential row first, else its env variable.

        Raises ``ConfigError`` naming the variable (no row, unset variable) or the tenant
        and key version (a row that cannot be decrypted) — never a value.
        """
        token = await self._resolve(config, SLACK_BOT)
        if token is None:
            return require_tenant_secret(config, "slack_bot_token_env")
        return token

    async def notion_token(self, config: AgentsConfig) -> str | None:
        """The tenant's Notion token: the credential row first, else its env variable.

        None when neither exists: the tenant is served Slack-only. A row that cannot be
        decrypted raises ``ConfigError`` naming the tenant and key version, never a
        value, and never falls back to the variable.
        """
        token = await self._resolve(config, NOTION)
        if token is None:
            return read_secret(config.secrets.notion_token_env) or None
        return token

    async def notion_connected(self, tenant_id: str) -> bool:
        """Whether the tenant has a stored Notion credential. Reads no token value."""
        return await self._store.get(tenant_id, NOTION) is not None

    async def notion_stored_at(self, tenant_id: str) -> datetime | None:
        """When the tenant's Notion credential was last stored. Reads no token value."""
        row = await self._store.get(tenant_id, NOTION)
        return None if row is None else row.updated_at

    async def google_user_token(self, tenant_id: str, kind: str = GOOGLE_USER) -> str | None:
        """The refresh token of the agent's Google user for one connection (``GOOGLE_USER`` or
        ``GOOGLE_CALENDAR_USER``), or None when that uses the deployment-created service
        account. A row that cannot be decrypted raises
        ``ConfigError`` naming the tenant and key version, never a value."""
        return await self._resolve_kind(tenant_id, kind)

    async def creator_notion_token(self, tenant_id: str, user_id: str) -> str | None:
        """The creator's kept Notion sign-in, or None when they never consented.

        The row only: a creator's token exists by consent, so there is no environment
        fallback. A row that cannot be decrypted raises ``ConfigError`` naming the tenant
        and key version, never a value.
        """
        return await self._resolve_kind(tenant_id, ids.notion_creator_kind(user_id))

    async def creator_consent(self, tenant_id: str, user_id: str) -> bool:
        """Whether the creator's Notion sign-in is stored. Reads no token value."""
        return await self._store.get(tenant_id, ids.notion_creator_kind(user_id)) is not None

    async def _resolve(self, config: AgentsConfig, kind: str) -> str | None:
        return await self._resolve_kind(config.tenant_id, kind)

    async def _resolve_kind(self, tenant_id: str, kind: str) -> str | None:
        row = await self._store.get(tenant_id, kind)
        if row is None:
            return None
        source = (row.key_version, row.ciphertext)
        entry = self._cache.get((tenant_id, kind))
        if entry is not None and entry[0] == source:
            return entry[1]
        token = await self._decrypt(tenant_id, kind, row)
        self._cache[(tenant_id, kind)] = (source, token)
        return token

    async def _decrypt(self, tenant_id: str, kind: str, row: Credential) -> str:
        """Decrypt with the tenant's key, reloading the keys once when it is missing."""
        try:
            return decrypt_for_tenant(
                self._keys, tenant_id, row.ciphertext, row.key_version
            ).decode()
        except TenantKeyError:
            # A tenant installed since the last key refresh: reload once, then retry.
            await self._keys.refresh()
        except InvalidTag:
            raise self._undecryptable(tenant_id, kind, row.key_version) from None
        try:
            return decrypt_for_tenant(
                self._keys, tenant_id, row.ciphertext, row.key_version
            ).decode()
        except (TenantKeyError, InvalidTag):
            raise self._undecryptable(tenant_id, kind, row.key_version) from None

    @staticmethod
    def _undecryptable(tenant_id: str, kind: str, version: int) -> ConfigError:
        return ConfigError(
            f"tenant '{tenant_id}': the stored {kind} credential cannot be decrypted with "
            f"key version {version}; restore the key or reinstall the app"
        )
