"""The connectors this deployment runs, keyed by the manifest's connector name.

The composition root: the one place that names concrete connectors. Everything that
differs from one connector to the next is a field of its ``ConnectorEntry``: how it is
built for an agent's grants, how its errors read, how its connection is checked, and what
people call it. Every caller looks the connector up here, so a new one is registered once.
A name that is not registered raises ``UnknownConnector``; it is never taken for another
connector. Only the words about one (``connector_words``) have an answer for every name.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field

from agentos.config import AgentVersion, Grants
from agentos.connectors import (
    calendar,
    calendar_errors,
    drive,
    drive_errors,
    notion,
    notion_errors,
)
from agentos.connectors.base import (
    ALL_CUSTOM,
    DEPLOYMENT_SETUP,
    SIGN_IN_LOST,
    Connector,
    ConnectorErrors,
    UnknownConnector,
)
from agentos.connectors.calendar import CalendarConnector
from agentos.connectors.drive import DriveConnector
from agentos.connectors.google_iam import GoogleAccounts
from agentos.connectors.notion import NotionConnector
from agentos.drive_connections import DriveConnection, DriveConnectionStore
from agentos.tenants import TenantRuntime


@dataclass(frozen=True)
class Connections:
    """What a connector reads its tenant's connection with, besides the tenant's runtime.
    None where the process has no Google set up."""

    google: GoogleAccounts | None = field(default=None, repr=False)
    drive: DriveConnectionStore | None = None
    calendar: DriveConnectionStore | None = None


NO_CONNECTIONS = Connections()

# What to do about a cause that only the operator can fix, the same for every Google service.
_GOOGLE_SETUP = (
    "This deployment's Google setup is not working.",
    "Ask whoever runs this deployment to fix its Google setup.",
)


@dataclass(frozen=True)
class ConnectorEntry:
    """One connector: everything the platform asks that differs between connectors."""

    name: str
    # What a page calls it, and the shorter name in a line about the connection.
    label: str
    short: str
    # The connector limited to one agent's grants.
    build: Callable[[TenantRuntime, AgentVersion, Connections], Connector]
    errors: ConnectorErrors
    # The kinds of grant held for it, in the words of a manifest's ``needs``.
    grant_kinds: Callable[[Grants], set[str]]
    # The plain words and the one fix for each cause that breaks the connection.
    cause_words: dict[str, tuple[str, str]]
    # Whether the tenant is connected now. True when this process cannot tell.
    connected: Callable[[TenantRuntime, Connections], Awaitable[bool]]
    # One cheap authenticated read. False when there is nothing to check it with.
    recheck: Callable[[TenantRuntime, Connections], Awaitable[bool]]
    # The Google account the tenant's connection acts as, or None for a connector without one.
    account: Callable[[str, Connections], Awaitable[DriveConnection | None]] | None = None


# --- Notion -----------------------------------------------------------------------------


def _notion(runtime: TenantRuntime, agent: AgentVersion, _: Connections) -> Connector:
    return NotionConnector(
        runtime.notion_api, agent.grants.notion_databases, users=runtime.notion_users
    )


async def _notion_connected(runtime: TenantRuntime, _: Connections) -> bool:
    return runtime.notion_api is not None


async def _notion_recheck(runtime: TenantRuntime, _: Connections) -> bool:
    if runtime.notion_api is None:
        return False
    await runtime.notion_api.bot_user_id()
    return True


# --- Google Drive -----------------------------------------------------------------------


def _drive(runtime: TenantRuntime, agent: AgentVersion, _: Connections) -> Connector:
    return DriveConnector(runtime.drive, agent.grants.drive, forms=agent.grants.forms)


async def _drive_account(tenant_id: str, connections: Connections) -> DriveConnection | None:
    return None if connections.drive is None else await connections.drive.get(tenant_id)


async def _drive_connected(runtime: TenantRuntime, connections: Connections) -> bool:
    if connections.drive is None:
        return True
    return await connections.drive.get(runtime.config.tenant_id) is not None


async def _drive_recheck(runtime: TenantRuntime, connections: Connections) -> bool:
    row = await _drive_account(runtime.config.tenant_id, connections)
    if row is None or connections.google is None:
        return False
    # The same read the settings page makes: the first page of what the account can see.
    await connections.google.list_shared(row.service_account_email)
    return True


# --- Google Calendar --------------------------------------------------------------------


def _calendar(runtime: TenantRuntime, agent: AgentVersion, connections: Connections) -> Connector:
    async def address() -> str | None:
        row = await _calendar_account(runtime.config.tenant_id, connections)
        return None if row is None else row.service_account_email

    return CalendarConnector(connections.google, address, agent.grants.calendars)


async def _calendar_account(tenant_id: str, connections: Connections) -> DriveConnection | None:
    return None if connections.calendar is None else await connections.calendar.get(tenant_id)


async def _calendar_connected(runtime: TenantRuntime, connections: Connections) -> bool:
    if connections.calendar is None:
        return True
    return await connections.calendar.get(runtime.config.tenant_id) is not None


async def _calendar_recheck(runtime: TenantRuntime, connections: Connections) -> bool:
    row = await _calendar_account(runtime.config.tenant_id, connections)
    if row is None or connections.google is None:
        return False
    await connections.google.check_calendar_access(row.service_account_email)
    return True


_ENTRIES: dict[str, ConnectorEntry] = {
    entry.name: entry
    for entry in (
        ConnectorEntry(
            name="notion",
            label="Notion",
            short="Notion",
            build=_notion,
            errors=notion_errors,
            grant_kinds=notion.grant_kinds,
            cause_words={
                SIGN_IN_LOST: (
                    "Notion no longer accepts this organisation's connection.",
                    "An admin can reconnect Notion on Settings.",
                ),
            },
            connected=_notion_connected,
            recheck=_notion_recheck,
        ),
        ConnectorEntry(
            name="drive",
            label="Google Drive",
            short="Drive",
            build=_drive,
            errors=drive_errors,
            grant_kinds=drive.grant_kinds,
            cause_words={
                SIGN_IN_LOST: (
                    "Google no longer accepts this organisation's Drive connection.",
                    "An admin can reconnect Drive on Settings.",
                ),
                DEPLOYMENT_SETUP: _GOOGLE_SETUP,
            },
            connected=_drive_connected,
            recheck=_drive_recheck,
            account=_drive_account,
        ),
        ConnectorEntry(
            name="calendar",
            label="Google Calendar",
            short="Calendar",
            build=_calendar,
            errors=calendar_errors,
            grant_kinds=calendar.grant_kinds,
            cause_words={
                SIGN_IN_LOST: (
                    "Google no longer accepts this organisation's Calendar connection.",
                    "An admin can reconnect Calendar on Settings.",
                ),
                DEPLOYMENT_SETUP: _GOOGLE_SETUP,
            },
            connected=_calendar_connected,
            recheck=_calendar_recheck,
            account=_calendar_account,
        ),
    )
}

# Every registered connector, in the order pages list them.
CONNECTORS: tuple[str, ...] = tuple(_ENTRIES)


def entry(name: str) -> ConnectorEntry:
    """The connector registered as ``name``, or ``UnknownConnector``."""
    found = _ENTRIES.get(name)
    if found is None:
        raise UnknownConnector(f"no connector is registered as '{name}'")
    return found


@dataclass(frozen=True)
class ConnectorWords:
    """What people call a connector, and its words for each cause that breaks it."""

    label: str
    short: str
    cause_words: dict[str, tuple[str, str]]


def _custom_words(name: str) -> ConnectorWords:
    lost = f"{name} no longer accepts this organisation's connection."
    causes = {SIGN_IN_LOST: (lost, "An admin can reconnect it on Settings.")}
    return ConnectorWords(name, name, causes)


_ALL_CUSTOM_WORDS = ConnectorWords("Other connected systems", "Every other connected system", {})


def connector_words(tenant_id: str, name: str, called: str = "") -> ConnectorWords:
    """The words for the tenant's connector ``name``. ``called`` is what the tenant calls a
    system it connected itself, when the caller knows. Never raises: a switch or a health line
    about a connector that is gone, or not one of ours, still reads as a sentence."""
    found = _ENTRIES.get(name)
    if found is not None:
        return ConnectorWords(found.label, found.short, found.cause_words)
    return (
        _ALL_CUSTOM_WORDS if name == ALL_CUSTOM else _custom_words(called or "A connected system")
    )


def find(name: str) -> ConnectorEntry | None:
    """The connector registered as ``name``, or None for a tenant's own system."""
    return _ENTRIES.get(name)


def connector_for(
    name: str,
    runtime: TenantRuntime,
    agent: AgentVersion,
    connections: Connections = NO_CONNECTIONS,
) -> Connector:
    """The connector ``name`` limited to the grants of this version of the agent."""
    return entry(name).build(runtime, agent, connections)


def error_classes() -> Iterator[ConnectorErrors]:
    """Every registered connector's error table, for an error whose source is unknown."""
    return (e.errors for e in _ENTRIES.values())


def held_grant_kinds(grants: Grants) -> set[str]:
    """The kinds of grant ``grants`` holds, across every connector, in the words of a
    manifest's ``needs``. Each connector says its own."""
    kinds: set[str] = set()
    for registered in _ENTRIES.values():
        kinds |= registered.grant_kinds(grants)
    return kinds
