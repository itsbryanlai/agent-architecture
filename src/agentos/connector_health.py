"""Connector health: a broken connection pauses its writes, never the worker.

A tenant's connection to a system can break on its own: a revoked Notion integration
token, a Drive agent user whose sign-in Google cancelled, a deleted Drive service
account. Agent health (``agent_health.py``) suspends one agent whose grants fail; this
tracks the tenant's **connector** itself, one row per tenant and connector (``notion``,
``drive``). No row means healthy. A broken connector refuses its writes in plain words
with the cause and the one fix — at draft, at Submit and just before the write — while
its reads still run, so a recovery is noticed. The kill switches (``switches.py``) stay
the admin's intent, untouched; the gate reads both.

A small classifier sorts a connector error into one cause: ``sign_in_lost`` (the
connection's own access is gone) and ``deployment_setup`` (the deployment's Google setup
is the operator's to fix) mark the connector broken; ``transient`` (rate limit, server
error, timeout) and ``item`` (one page or file gone or not shared) never change connector
health — agent health owns a lost grant. Detection is from real calls (a sign-in-lost or
deployment-setup error marks the connector broken, one write per transition, not per
call) plus a background re-check of **broken** connectors only, at most every few minutes,
with one cheap authenticated read (Notion's bot user, Drive's first shared-items page); a
pass marks the connector healthy again. A healthy connector is not polled. A reconnect or
sign-in on Settings marks it healthy at once.

Each transition — to broken, or back to healthy — is audited as ``connector_health`` and
told to the tenant's admins once, with an idempotency key named by the transition (the
break's start), so a repeated or overlapping check tells nobody twice (the ``agent_health`` pattern). The
audit row and the row commit in one transaction; a ``deployment_setup`` cause is also
logged at error level with the tenant ID, for the operator. A cause names the connection
and the problem, never document content.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from enum import Enum
from typing import Any, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.audit import AuditStore, canonical_sha256
from agentos.connectors import drive_errors, notion_errors
from agentos.connectors.google_iam import (
    DRIVE_DISABLED_REASONS,
    GoogleAccounts,
    GoogleError,
)
from agentos.drive_connections import DriveConnectionStore
from agentos.members import ADMIN, MemberStore
from agentos.models import AuditEvent
from agentos.slack_client import SlackPoster
from agentos.stores import IdempotencyStore, joined_transaction, tenant_transaction
from agentos.switches import DRIVE, NOTION
from agentos.tenants import TenantRegistry
from agentos.unit_of_work import InMemoryUnitOfWork, UnitOfWork
from agentos.usage import utcnow

log = logging.getLogger("agentos.connector_health")

HEALTHY = "healthy"
BROKEN = "broken"

SIGN_IN_LOST = "sign_in_lost"
DEPLOYMENT_SETUP = "deployment_setup"
TRANSIENT = "transient"
ITEM = "item"
BREAKING_CAUSES = (SIGN_IN_LOST, DEPLOYMENT_SETUP)  # the causes that mark a connector broken

IDENTITY = "system:connector-health"

# A broken connector is re-checked at most this often, however often the refresh runs.
# A healthy connector is never polled: real calls find a break.
CONNECTOR_RECHECK_SECONDS = 300.0

# The plain words and the one fix per cause, in one table. The store keeps the code; the
# words live here once. A deployment_setup cause is the operator's to fix, so its words say
# so rather than asking the customer admin to reconnect.
CAUSE_WORDS: dict[str, dict[str, tuple[str, str]]] = {
    NOTION: {
        SIGN_IN_LOST: (
            "Notion no longer accepts this organisation's connection.",
            "An admin can reconnect Notion on Settings.",
        ),
    },
    DRIVE: {
        SIGN_IN_LOST: (
            "Google no longer accepts this organisation's Drive connection.",
            "An admin can reconnect Drive on Settings.",
        ),
        DEPLOYMENT_SETUP: (
            "This deployment's Google setup is not working.",
            "Ask whoever runs this deployment to fix its Google setup.",
        ),
    },
}


def cause_text(connector: str, cause: str | None) -> str:
    """The plain words for a stored cause; an unknown cause still reads as a problem."""
    return CAUSE_WORDS.get(connector, {}).get(cause or "", ("The connection reported a problem.",))[
        0
    ]


def cause_fix(connector: str, cause: str | None) -> str:
    """The one thing to do for a stored cause."""
    return CAUSE_WORDS.get(connector, {}).get(
        cause or "", ("", "An admin can check the connection on Settings.")
    )[1]


def broken_refusal_text(connector: str, cause: str | None) -> str:
    """The line a refused write shows: the cause, the fix, and that nothing changed."""
    return f"{cause_text(connector, cause)} {cause_fix(connector, cause)} Nothing was changed."


def broken_notice_text(connector: str, cause: str | None) -> str:
    """What the admins are told when a connector goes broken: the cause and the fix."""
    return f"{cause_text(connector, cause)} {cause_fix(connector, cause)}"


def recovered_notice_text(connector: str) -> str:
    """What the admins are told when a connector's access check passes again."""
    return f"{connector.capitalize()} is connected again: its access check passed."


class ConnectorBroken(Exception):
    """The connector's own access is gone: its writes are refused until a check passes."""

    def __init__(self, connector: str, cause: str | None):
        super().__init__(broken_refusal_text(connector, cause))
        self.connector = connector
        self.cause = cause


def _notion_code(err: BaseException) -> str | None:
    code = getattr(err, "code", None)
    if code is None:
        return None
    return code.value if isinstance(code, Enum) else str(code)


def classify(connector: str, err: BaseException) -> str:
    """The cause of a connector error: what it means for the connection's health.

    Only ``sign_in_lost`` and ``deployment_setup`` mark a connector broken. A transient
    failure (rate limit, server error, timeout) and an item problem (one page or file gone
    or not shared) never change connector health. An error the connector's table does not
    recognise is transient: it never marks a connection broken on a guess.
    """
    if connector == NOTION:
        if not notion_errors.is_notion_error(err):
            return TRANSIENT
        entry = notion_errors.entry_for(err)
        if entry is not None and entry.retryable:
            return TRANSIENT
        if _notion_code(err) == "unauthorized":
            return SIGN_IN_LOST
        return ITEM
    if connector == DRIVE:
        if not isinstance(err, GoogleError):
            return TRANSIENT
        if err.code == "reconnect_needed":
            return SIGN_IN_LOST
        if err.code in ("invalid_key", "not_configured", "oauth_client_rejected"):
            return DEPLOYMENT_SETUP
        if err.status is None:
            # An IAM or settings error (no Drive read status): a refused mint means the
            # deployment's service account lacks a role; not_found means Google could not
            # find the account or the project. A mint for a missing account is not here:
            # it carries status 401.
            if err.code == "permission_denied":
                return DEPLOYMENT_SETUP
            if err.code == "not_found":
                return SIGN_IN_LOST
            return TRANSIENT
        if err.status == 401:
            # Google no longer accepts the token it minted for this account.
            return SIGN_IN_LOST
        if err.status == 403 and err.reason in DRIVE_DISABLED_REASONS:
            return DEPLOYMENT_SETUP
        entry = drive_errors.entry_for(err)
        if entry is not None and entry.retryable:
            return TRANSIENT
        return ITEM
    return TRANSIENT


@dataclass(frozen=True)
class ConnectorHealth:
    """One connector's health as the last check found it.

    ``since`` is when the connector became broken (None while healthy); ``checked_at`` is
    when the last check ran. ``checked_at`` bounds the next re-check of a broken connector;
    ``since`` names the transition's audit event and notices.
    """

    tenant_id: str
    connector: str
    status: str
    cause: str | None
    since: datetime | None
    checked_at: datetime


class ConnectorHealthStore(Protocol):
    async def get(self, tenant_id: str, connector: str) -> ConnectorHealth | None:
        """The connector's health row, or None when no check has recorded one (healthy)."""
        ...

    async def list(self, tenant_id: str) -> list[ConnectorHealth]:
        """Every health row of the tenant, by connector name."""
        ...

    async def record(self, health: ConnectorHealth, conn: Any = None) -> bool:
        """Store the check's result. True when the status changed (a transition).

        A first check that finds the connector healthy is not a transition. The cause,
        since and checked_at are stored whether or not the status changed. ``conn`` is the
        connection of a unit of work, so the row and its audit event commit together. Two
        overlapping calls see one transition: the second reads the row the first wrote.
        """
        ...

    async def touch_broken(
        self, tenant_id: str, connector: str, checked_at: datetime, cause: str | None = None
    ) -> bool:
        """Set ``checked_at``, and the cause when one is given, of a row that is still broken;
        False when it no longer is (a reconnect landed first), so a failed re-check never
        undoes a reconnect."""
        ...


class InMemoryConnectorHealthStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], ConnectorHealth] = {}

    def snapshot(self) -> dict[tuple[str, str], ConnectorHealth]:
        """The rows as they are now, for ``InMemoryUnitOfWork``."""
        return dict(self._rows)

    def restore(self, state: dict[tuple[str, str], ConnectorHealth]) -> None:
        self._rows = dict(state)

    async def get(self, tenant_id: str, connector: str) -> ConnectorHealth | None:
        return self._rows.get((tenant_id, connector))

    async def list(self, tenant_id: str) -> list[ConnectorHealth]:
        return sorted(
            (h for (t, _), h in self._rows.items() if t == tenant_id),
            key=lambda h: h.connector,
        )

    async def record(self, health: ConnectorHealth, conn: Any = None) -> bool:
        key = (health.tenant_id, health.connector)
        old = self._rows.get(key)
        self._rows[key] = health
        return (old.status if old is not None else HEALTHY) != health.status

    async def touch_broken(
        self, tenant_id: str, connector: str, checked_at: datetime, cause: str | None = None
    ) -> bool:
        key = (tenant_id, connector)
        old = self._rows.get(key)
        if old is None or old.status != BROKEN:
            return False
        self._rows[key] = replace(old, checked_at=checked_at, cause=cause or old.cause)
        return True


_COLUMNS = "tenant_id, connector, status, cause, since, checked_at"


class PostgresConnectorHealthStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def get(self, tenant_id: str, connector: str) -> ConnectorHealth | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM connector_health WHERE tenant_id = %s AND connector = %s",
                (tenant_id, connector),
            )
            row = await cur.fetchone()
        return None if row is None else ConnectorHealth(*row)

    async def list(self, tenant_id: str) -> list[ConnectorHealth]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM connector_health WHERE tenant_id = %s ORDER BY connector",
                (tenant_id,),
            )
            return [ConnectorHealth(*row) for row in await cur.fetchall()]

    async def record(self, health: ConnectorHealth, conn: Any = None) -> bool:
        async with joined_transaction(self._pool, health.tenant_id, conn) as db:
            # One transition under concurrency: a transaction-scoped lock on the row's key
            # makes an overlapping check wait for this one, then read the row it wrote.
            await db.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"{health.tenant_id}:connector-health:{health.connector}",),
            )
            cur = await db.execute(
                "SELECT status, since FROM connector_health "
                "WHERE tenant_id = %s AND connector = %s",
                (health.tenant_id, health.connector),
            )
            prev = await cur.fetchone()
            since = health.since
            if prev is not None and prev[0] == BROKEN == health.status and prev[1] is not None:
                since = prev[1]
            await db.execute(
                """
                INSERT INTO connector_health (tenant_id, connector, status, cause, since,
                                              checked_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, connector) DO UPDATE SET
                  status = EXCLUDED.status,
                  cause = EXCLUDED.cause,
                  since = EXCLUDED.since,
                  checked_at = EXCLUDED.checked_at
                """,
                (
                    health.tenant_id,
                    health.connector,
                    health.status,
                    health.cause,
                    since,
                    health.checked_at,
                ),
            )
        return (prev[0] if prev is not None else HEALTHY) != health.status

    async def touch_broken(
        self, tenant_id: str, connector: str, checked_at: datetime, cause: str | None = None
    ) -> bool:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE connector_health SET checked_at = %s, cause = COALESCE(%s, cause) "
                "WHERE tenant_id = %s AND connector = %s AND status = 'broken'",
                (checked_at, cause, tenant_id, connector),
            )
            return cur.rowcount > 0


def _is_user_id(value: str) -> bool:
    """A Slack user ID, so a placeholder admin is not messaged."""
    return len(value) > 2 and value[0] in "UW" and value.replace("_", "").isalnum()


class ConnectorHealthChecker:
    """Records a tenant's connector health and tells its admins once per transition.

    The worker calls ``note_error`` where a real call classifies a connector error, and
    runs the background re-check of broken connectors; the console calls ``mark_healthy``
    when an admin reconnects. ``slack_for`` and ``admins_for`` resolve the tenant's Slack
    client and configured admins, so the worker (a registry) and the console (a resolver)
    both build one. A failure to record or notify never escapes into the call that found
    the error: it is logged with the tenant and connector, and the health state stands.
    """

    def __init__(
        self,
        store: ConnectorHealthStore,
        audit: AuditStore,
        idem: IdempotencyStore,
        members: MemberStore,
        *,
        slack_for: Callable[[str], Awaitable[SlackPoster]],
        admins_for: Callable[[str], Awaitable[Sequence[str]]],
        uow: UnitOfWork | None = None,
        clock: Callable[[], datetime] = utcnow,
    ):
        self.store = store
        self._audit = audit
        self._idem = idem
        self._members = members
        self._slack_for = slack_for
        self._admins_for = admins_for
        self._uow = uow if uow is not None else InMemoryUnitOfWork(store, audit)
        self._clock = clock

    async def note_error(self, tenant_id: str, connector: str, err: BaseException) -> None:
        """Mark the connector broken when a real call's error is a lost sign-in or a
        deployment fault. One write per transition: an already-broken connector records
        only a changed cause, and nobody is told again. A transient or item error changes no
        health."""
        cause = classify(connector, err)
        if cause not in BREAKING_CAUSES:
            return
        try:
            row = await self.store.get(tenant_id, connector)
            broken = row is not None and row.status == BROKEN
            if broken and row.cause == cause:
                return
            if cause == DEPLOYMENT_SETUP:
                log.error(
                    "connector health tenant_id=%s connector=%s cause=%s",
                    tenant_id,
                    connector,
                    cause,
                )
            if broken:
                # The re-check keeps its own time, however often real calls find a new cause.
                await self.store.touch_broken(tenant_id, connector, row.checked_at, cause)
                return
            await self._record(tenant_id, connector, BROKEN, cause, row)
        except Exception as record_err:  # noqa: BLE001 - the call that found the error must stand
            log.warning(
                "connector health not recorded tenant_id=%s connector=%s error_type=%s",
                tenant_id,
                connector,
                type(record_err).__name__,
            )

    async def mark_healthy(self, tenant_id: str, connector: str) -> None:
        """Mark a broken connector healthy at once (a reconnect on Settings). A connector
        already healthy records nothing. Best effort: the reconnect itself already stands."""
        try:
            row = await self.store.get(tenant_id, connector)
            if row is None or row.status != BROKEN:
                return
            await self._record(tenant_id, connector, HEALTHY, None, row)
        except Exception as err:  # noqa: BLE001 - the reconnect stands even if this fails
            log.warning(
                "connector health not marked healthy tenant_id=%s connector=%s error_type=%s",
                tenant_id,
                connector,
                type(err).__name__,
            )

    async def forget(self, tenant_id: str, connector: str) -> None:
        """A disconnect removes the connection, so its health goes with it: no row means
        healthy. Silent (the disconnect is audited on its own, nobody is told a connector
        they removed is 'connected again'). Best effort."""
        try:
            row = await self.store.get(tenant_id, connector)
            if row is None or row.status != BROKEN:
                return
            await self.store.record(
                ConnectorHealth(tenant_id, connector, HEALTHY, None, None, self._clock())
            )
        except Exception as err:  # noqa: BLE001 - the disconnect stands even if this fails
            log.warning(
                "connector health not cleared tenant_id=%s connector=%s error_type=%s",
                tenant_id,
                connector,
                type(err).__name__,
            )

    async def record_recheck(self, tenant_id: str, connector: str, cause: str) -> None:
        """A background re-check that still fails: move checked_at so the next re-check is
        bounded, and store the cause it found when that explains a break. The write only lands
        on a row that is still broken, so a reconnect that came first stands. No transition, so
        no audit event and no notice."""
        found = cause if cause in BREAKING_CAUSES else None
        await self.store.touch_broken(tenant_id, connector, self._clock(), found)

    async def _record(
        self, tenant_id: str, connector: str, status: str, cause: str | None, old
    ) -> None:
        checked_at = self._clock()
        if status == BROKEN:
            since = (
                old.since
                if old is not None and old.status == BROKEN and old.since is not None
                else checked_at
            )
        else:
            since = None
        row = ConnectorHealth(tenant_id, connector, status, cause, since, checked_at)
        # The transition is named by when the break began, which every check that races to
        # it agrees on once the store has serialised them; a recovery closes that break.
        broke_at = since if status == BROKEN else (old.since if old is not None else None)
        if broke_at is None:
            broke_at = checked_at
        async with self._uow.begin(tenant_id) as conn:
            changed = await self.store.record(row, conn=conn)
            if changed:
                await self._audit.record(
                    AuditEvent(
                        tenant_id=tenant_id,
                        event_key=ids.audit_connector_health_key(
                            tenant_id, connector, status, broke_at.isoformat()
                        ),
                        kind="connector_health",
                        agent_id=None,
                        agent_version=None,
                        requester_user_id=IDENTITY,
                        identity=IDENTITY,
                        tool=status,
                        target=connector,
                        output_sha256=canonical_sha256(cause) if cause is not None else None,
                    ),
                    conn=conn,
                )
        if not changed:
            return
        log.info(
            "connector health tenant_id=%s connector=%s status=%s", tenant_id, connector, status
        )
        text = (
            broken_notice_text(connector, cause)
            if status == BROKEN
            else recovered_notice_text(connector)
        )
        people = await self._admins(tenant_id)
        await self._notify(tenant_id, connector, status, broke_at, people, text)

    async def _admins(self, tenant_id: str) -> list[str]:
        """The tenant's configured and stored admins, each once. A lookup that fails is
        logged and skipped; the people it could resolve are still told."""
        people: list[str] = list(await self._admins_for(tenant_id))
        try:
            members = await self._members.list_members(tenant_id)
        except Exception as err:  # noqa: BLE001 - the health state stands even if a lookup fails
            log.warning(
                "tenant_id=%s member lookup failed error_type=%s", tenant_id, type(err).__name__
            )
            members = []
        people.extend(m.user_id for m in members if m.role == ADMIN)
        return list(dict.fromkeys(p for p in people if _is_user_id(p)))

    async def _notify(self, tenant_id, connector, status, broke_at, people, text) -> None:
        try:
            slack = await self._slack_for(tenant_id)
        except Exception as err:  # noqa: BLE001 - the health state stands even if Slack is down
            log.warning(
                "tenant_id=%s connector=%s health notice not sent error_type=%s",
                tenant_id,
                connector,
                type(err).__name__,
            )
            return
        for person in people:
            key = ids.connector_health_notice_key(
                tenant_id, connector, status, broke_at.isoformat(), person
            )
            if await self._idem.get(tenant_id, key) is not None:
                continue
            try:
                channel = await slack.open_dm(person)
                ts = await slack.post_message(channel, text)
                await self._idem.put_if_absent(tenant_id, key, {"ts": ts})
            except Exception as err:  # noqa: BLE001 - the health state stands even if a DM fails
                log.warning(
                    "tenant_id=%s connector=%s health notice not sent error_type=%s",
                    tenant_id,
                    connector,
                    type(err).__name__,
                )


async def _recheck_one(
    checker: ConnectorHealthChecker,
    registry: TenantRegistry,
    google: GoogleAccounts | None,
    drive_connections: DriveConnectionStore | None,
    tenant_id: str,
    row: ConnectorHealth,
) -> None:
    """One cheap authenticated read of a broken connector; a pass marks it healthy.

    Notion reads its own bot user; Drive lists the first page of what its account can see
    (the same read the settings page makes). A connector with no client or connection row
    is left broken: there is nothing to check it with.
    """
    connector = row.connector
    try:
        if connector == NOTION:
            api = registry.get(tenant_id).notion_api
            if api is None:
                return
            await api.bot_user_id()
        elif connector == DRIVE:
            if google is None or drive_connections is None:
                return
            connection = await drive_connections.get(tenant_id)
            if connection is None:
                return
            await google.list_shared(connection.service_account_email)
        else:
            return
    except Exception as err:  # noqa: BLE001 - one connector's failed check never stops the pass
        cause = classify(connector, err)
        log.warning(
            "connector health recheck still broken tenant_id=%s connector=%s cause=%s",
            tenant_id,
            connector,
            cause,
        )
        await checker.record_recheck(tenant_id, connector, cause)
        return
    await checker.mark_healthy(tenant_id, connector)


async def refresh_connector_health_once(
    checker: ConnectorHealthChecker,
    registry: TenantRegistry,
    google: GoogleAccounts | None,
    drive_connections: DriveConnectionStore | None,
    now: datetime,
    recheck_after: float = CONNECTOR_RECHECK_SECONDS,
) -> None:
    """One refresh pass: re-check the broken connectors of every served tenant that are due.

    A healthy connector is never polled. One tenant's pass failing never skips the rest:
    the failure is logged with the tenant ID and the error type, and the pass goes on.
    """
    for tenant_id in registry.tenants():
        try:
            for row in await checker.store.list(tenant_id):
                if row.status != BROKEN:
                    continue
                if (now - row.checked_at).total_seconds() < recheck_after:
                    continue
                await _recheck_one(checker, registry, google, drive_connections, tenant_id, row)
        except Exception as err:  # noqa: BLE001 - one tenant never stops the pass
            log.error(
                "tenant_id=%s connector health refresh failed error_type=%s",
                tenant_id,
                type(err).__name__,
            )


async def run_connector_health_refresh(
    checker: ConnectorHealthChecker,
    registry: TenantRegistry,
    google: GoogleAccounts | None,
    drive_connections: DriveConnectionStore | None,
    interval_seconds: float,
    clock: Callable[[], datetime] = utcnow,
) -> None:
    """Refresh forever on the directory cadence. A failed pass is logged, not fatal."""
    while True:
        await asyncio.sleep(interval_seconds)
        try:
            await refresh_connector_health_once(
                checker, registry, google, drive_connections, clock()
            )
        except Exception as err:  # noqa: BLE001 - the loop must outlive one failed pass
            log.error("connector health refresh failed: %s", type(err).__name__)
