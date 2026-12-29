"""Agents in the database: numbered versions with a publish lifecycle.

A version is a ``draft`` while it is edited, ``pending`` once it is submitted
for approval, ``published`` when an approver publishes it, and ``superseded``
when a later version is published. At most one version of an agent is
published, and a worker loads that one on each turn. A published version never
changes. An edit starts a new draft, so a narrowed grant or a new prompt takes
effect only when the draft is published, and then on the next call.

Moves a version may make: draft to pending, pending to draft (withdrawn or
rejected), pending to published, published to superseded. The database
enforces them with a trigger for every role; the in-memory store mirrors them.

A version is approved by its content, not by its number. Submit stores the SHA-256 of
the canonical JSON of the definition as ``definition_sha256`` (withdraw clears it), and
a publish names the hash the approver was shown: when the version now carries another
(it was withdrawn, edited and submitted again under the same number) the publish is
refused with ``VersionChanged``.

An edit works the same way: it names the hash of the definition the person was looking at
(``AgentVersionRecord.base_sha256``) and is refused with ``DraftChanged`` when the draft
holds another. An agent has one open version at a time, the newest draft or pending one
numbered above the published version: ``open_draft`` returns it instead of making a second,
unless the person names it as the one to replace (``Replaces``). A lower one can never be
published, so it is only history. Submit, withdraw, edit and publish take the tenant's
lock, so none of them lands between another one's read and update.

Each write method takes an optional ``conn``. The control plane passes the connection of
its unit of work (``unit_of_work.py``) so the change and its audit event commit together.

``definition`` is one agent block in the YAML shape, without ``version`` (the
store assigns it as the agent's highest number plus one). It is parsed by
``config.parse_agent``, the same function that reads the YAML file, and the
front-door rules (``config.check_front_doors``) hold for a tenant's published
set: a publish or import that would break them is refused.

The store records who approved a publish and does not decide who may. The
check for who is allowed to approve belongs in ``control.py``, the one service
layer that calls the write methods; this module is below it. The store does
refuse a publish of a version lower than the one already published, so no
caller can roll an agent back by publishing an old version. A rollback is a new
draft copied from the old version, then submitted and published.

Tenant settings (``default_agent``, ``channels``, workspace, the names of the
secret variables) live in the ``tenants`` table (``agentos.tenant_store``). The
YAML file is only the source of two one-time imports, its tenant section and its
``agents`` section::

    uv run python -m agentos.tenant_store import
    uv run python -m agentos.agent_store import
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import logging
import sys
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Protocol

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.audit import AuditStore, canonical_sha256, insert_event
from agentos.config import (
    AgentsConfig,
    AgentVersion,
    ConfigError,
    TenantsConfig,
    agent_definition,
    channel_audience_problems,
    check_agent_id,
    check_front_doors,
    parse_agent,
)
from agentos.connectors.notion import normalize_id
from agentos.models import AuditEvent
from agentos.stores import joined_transaction, tenant_transaction

log = logging.getLogger("agentos.agent_store")

IMPORT_USER = "import:yaml"

DRAFT = "draft"
PENDING = "pending"
PUBLISHED = "published"
SUPERSEDED = "superseded"

# The moves the database trigger allows. The in-memory store applies the same table.
ALLOWED_MOVES = {
    (DRAFT, PENDING),
    (PENDING, DRAFT),
    (PENDING, PUBLISHED),
    (PUBLISHED, SUPERSEDED),
}


class AgentStoreError(ValueError):
    """The change is not allowed or names nothing that exists."""


class AgentNotFound(AgentStoreError):
    """The change names an agent or a version that does not exist."""


class VersionChanged(AgentStoreError):
    """The version is not the one the approver was shown: its content changed since."""


class DraftChanged(AgentStoreError):
    """The definition is not the one the person edited from; nothing was written.

    Carries who changed the version last (None on a row from before that was recorded)
    and when."""

    def __init__(self, changed_by: str | None, changed_at: datetime | None):
        self.changed_by, self.changed_at = changed_by, changed_at
        super().__init__(
            f"{changed_by or 'someone'} changed this agent since you opened it. "
            "Your changes were not saved; read it again and redo them."
        )


class WaitingForApproval(AgentStoreError):
    """An edit of a version that is submitted, which is withdrawn first, or a second
    submit of it."""

    def __init__(
        self, message: str = "This change is waiting for approval. Withdraw it to edit it."
    ) -> None:
        super().__init__(message)


@dataclass(frozen=True)
class Replaces:
    """The open version a new draft takes the place of, as the person was shown it."""

    version: int
    base_sha256: str


@dataclass(frozen=True)
class AgentVersionRecord:
    """One stored version of an agent, with its lifecycle."""

    tenant_id: str
    agent_id: str
    version: int
    status: str
    definition: dict[str, Any]
    created_by: str
    created_at: datetime | None = None
    submitted_by: str | None = None
    submitted_at: datetime | None = None
    approved_by: str | None = None
    published_at: datetime | None = None
    definition_sha256: str | None = None  # set by submit; None while a draft
    changed_at: datetime | None = None  # last definition change, submit or withdraw
    changed_by: str | None = None  # who made that change; None when it was not recorded

    @property
    def base_sha256(self) -> str:
        """The hash an edit made from this definition names, whatever the status."""
        return canonical_sha256(self.definition)

    def agent(self) -> AgentVersion:
        """The definition parsed and validated like a YAML agent block.

        A stored version loads leniently: an action name the manifests no longer know is
        ignored (and logged), so an old version never stops loading. The write paths parse
        strictly before they store."""
        agent = parse_agent(self.agent_id, self.definition, self.version, strict=False)
        listed = self.definition.get("actions")
        if (
            isinstance(listed, list)
            and agent.actions is not None
            and len(listed) != len(agent.actions)
        ):
            log.warning(
                "stored version lists actions no connector offers; ignored "
                "tenant_id=%s agent_id=%s version=%s count=%s",
                self.tenant_id,
                self.agent_id,
                self.version,
                len(listed) - len(agent.actions),
            )
        return agent


@dataclass(frozen=True)
class AgentRecord:
    """An agent as a whole: who created it. Its versions are ``AgentVersionRecord``."""

    tenant_id: str
    agent_id: str
    created_by: str
    created_at: datetime | None = None


@dataclass(frozen=True)
class AgentSummary:
    """An agent as a list shows it: what is on, and the open change if there is one. Small
    values only, so a list of every agent never reads their definitions."""

    agent_id: str
    created_by: str
    created_at: datetime | None
    name: str
    description: str
    live_version: int | None = None
    published_at: datetime | None = None
    open_version: int | None = None
    open_status: str | None = None
    open_by: str | None = None  # who submitted it, or made it while it is a draft
    changed_at: datetime | None = None


@dataclass
class ImportResult:
    imported: list[str] = dataclasses.field(default_factory=list)
    skipped: list[str] = dataclasses.field(default_factory=list)


class AgentStore(Protocol):
    # --- reads ---------------------------------------------------------------

    async def published(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> AgentVersion | None:
        """The agent's published version, or None when it has none."""
        ...

    async def published_all(self, tenant_id: str, conn: Any = None) -> dict[str, AgentVersion]:
        """The published version of every agent of the tenant that has one."""
        ...

    async def get_version(
        self, tenant_id: str, agent_id: str, version: int, conn: Any = None
    ) -> AgentVersionRecord | None: ...

    async def versions(self, tenant_id: str, agent_id: str) -> list[AgentVersionRecord]:
        """Every version of one agent, newest first."""
        ...

    async def open_versions(self, tenant_id: str, since: datetime) -> list[AgentVersionRecord]:
        """Every draft or pending version of the tenant changed at or after ``since``."""
        ...

    async def touch_open_versions(
        self,
        tenant_id: str,
        agent_id: str,
        page_ids: set[str],
        conn: Any = None,
        changed_by: str | None = None,
    ) -> None:
        """Set ``changed_at`` and ``changed_by`` on the agent's draft and pending versions that grant one of
        these Notion pages (normalised IDs). Nothing else of a version changes."""
        ...

    async def get_agent(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> AgentRecord | None: ...

    async def list_agents(self, tenant_id: str) -> list[AgentRecord]:
        """Every agent of the tenant, drafts included, by agent ID."""
        ...

    async def summaries(self, tenant_id: str) -> list[AgentSummary]:
        """Every agent as a list shows it, by agent ID. The name and description are those
        that are on, or the open version's while nothing is."""
        ...

    # --- writes --------------------------------------------------------------

    async def create_agent(
        self,
        tenant_id: str,
        agent_id: str,
        definition: dict[str, Any],
        created_by: str,
        conn: Any = None,
    ) -> AgentVersionRecord:
        """Create the agent with version 1 as a draft."""
        ...

    async def create_draft(
        self,
        tenant_id: str,
        agent_id: str,
        created_by: str,
        from_version: int | None = None,
        conn: Any = None,
    ) -> AgentVersionRecord:
        """A new draft copied from ``from_version``, or from the published version.

        It is made whether or not another version is open; ``open_draft`` is what a person's
        request goes through."""
        ...

    async def open_draft(
        self,
        tenant_id: str,
        agent_id: str,
        created_by: str,
        from_version: int | None = None,
        conn: Any = None,
        replaces: Replaces | None = None,
    ) -> tuple[AgentVersionRecord, bool]:
        """The agent's open version (the newest draft or pending one above the published
        version), or a new draft when none is open, and whether this call made it. Decided
        under a lock, so two requests at once get the same one.

        With ``replaces`` a new draft is made although a version is open: it is newer, so it
        is the open one from then on, and the earlier one is left as it is. ``DraftChanged``
        when the open version is not the one named, or holds another definition."""
        ...

    async def replace_draft(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        definition: dict[str, Any],
        conn: Any = None,
        changed_by: str | None = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        """Replace a draft's definition. Any other status is refused.

        ``base_sha256`` is the hash of the definition the new one was made from; the write
        is refused with ``DraftChanged`` when the version holds another. A version that
        already holds the new definition is returned as it is, so a repeated request is not
        refused for its own first attempt. Without it nothing is compared: only for a caller
        that no person's page stands behind."""
        ...

    async def update_draft(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        change: Callable[[AgentVersionRecord], dict[str, Any]],
        conn: Any = None,
        changed_by: str | None = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        """Replace a draft's definition with ``change(current version)``, the read and
        the write under one lock, so a concurrent edit is never overwritten.
        ``base_sha256`` is checked as in ``replace_draft``."""
        ...

    async def submit(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        submitted_by: str,
        conn: Any = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        """Draft to pending, storing the hash of the definition submitted. ``DraftChanged``
        when that is not ``base_sha256``, the one the submitter was looking at."""
        ...

    async def withdraw(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        conn: Any = None,
        changed_by: str | None = None,
    ) -> AgentVersionRecord:
        """Pending back to draft: the submitter withdraws it or an approver rejects it."""
        ...

    async def publish(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        approved_by: str,
        reviewed_sha256: str | None = None,
        conn: Any = None,
    ) -> AgentVersionRecord:
        """Pending to published; the agent's previous published version becomes superseded.

        ``reviewed_sha256`` is the hash the approver was shown; the publish is refused with
        ``VersionChanged`` when the version carries another. Without it the version that is
        pending now is published (a caller that showed nobody a page, like a script).
        Refused with ``AgentStoreError`` when a higher version is already published, and
        with ``ConfigError`` when the tenant's published set would break the front-door
        rules.
        """
        ...

    async def import_agents(
        self, tenant_id: str, agents: dict[str, AgentVersion], imported_by: str = IMPORT_USER
    ) -> ImportResult:
        """Insert each agent that has no row yet as version 1, published.

        An agent that already exists is skipped. The published set after the
        import is checked like a publish.
        """
        ...


def import_event(
    tenant_id: str, agent_id: str, definition: dict[str, Any], imported_by: str
) -> AuditEvent:
    """The audit event for one agent the import inserted as version 1.

    The import is its own requester and approver, as the version row records. The
    definition is hashed, never stored.
    """
    return AuditEvent(
        tenant_id=tenant_id,
        event_key=ids.audit_import_key(tenant_id, agent_id),
        kind="agent_import",
        agent_id=agent_id,
        agent_version=1,
        requester_user_id=imported_by,
        identity=f"user:{imported_by}",
        input_sha256=canonical_sha256(definition),
        approver_user_id=imported_by,
    )


def check_publish(published: dict[str, AgentVersion], new: AgentVersion) -> None:
    """Raise ``ConfigError`` when publishing ``new`` would break the front-door rules."""
    try:
        check_front_doors({**published, new.agent_id: new})
    except ConfigError as err:
        raise ConfigError(f"cannot publish agent '{new.agent_id}': {err}") from err


def _without_version(definition: dict[str, Any]) -> dict[str, Any]:
    """The block as stored. The store assigns the version number, so a given one is dropped."""
    return {k: v for k, v in definition.items() if k != "version"}


def _validated(agent_id: str, definition: dict[str, Any]) -> dict[str, Any]:
    """The definition to store, after parsing it exactly as a YAML block is parsed."""
    if not isinstance(definition, dict):
        raise ConfigError(f"agent '{agent_id}': the definition must be a mapping")
    stored = _without_version(definition)
    try:
        parse_agent(agent_id, stored, 1)
    except ConfigError:
        raise
    except (ValueError, TypeError, AttributeError) as err:
        # A value of the wrong type (a word where a number goes) is a bad definition too.
        raise ConfigError(f"agent '{agent_id}': the definition is invalid ({err})") from err
    approval = stored.get("approval") or {}
    if "approvers" in approval and not approval["approvers"]:
        # Nobody named is the same as no field, for the hash and for an earlier release.
        stored = {**stored, "approval": {k: v for k, v in approval.items() if k != "approvers"}}
    for key in ("triggers", "partners"):
        if not stored.get(key):
            stored.pop(key, None)
    return stored


def _grants_a_page(record: AgentVersionRecord, page_ids: set[str]) -> bool:
    return any(normalize_id(g.id) in page_ids for g in record.agent().grants.notion_pages)


def _stale(agent_id: str, version: int, published: int) -> AgentStoreError:
    return AgentStoreError(
        f"agent '{agent_id}' version {version} is older than the published version "
        f"{published}; copy it into a new draft to roll back"
    )


def _no_such(agent_id: str, version: int) -> AgentNotFound:
    return AgentNotFound(f"agent '{agent_id}' has no version {version}")


def version_changed(agent_id: str, version: int) -> VersionChanged:
    return VersionChanged(
        f"agent '{agent_id}' version {version} changed since you opened it; "
        "reload the page and review it again"
    )


def live_version(rows: list[AgentVersionRecord]) -> AgentVersionRecord | None:
    """The published one of an agent's versions."""
    return next((r for r in rows if r.status == PUBLISHED), None)


def open_version(rows: list[AgentVersionRecord]) -> AgentVersionRecord | None:
    """The open one of an agent's versions, given newest first: the newest draft or pending
    one numbered above the published version."""
    live = live_version(rows)
    floor = 0 if live is None else live.version
    return next((r for r in rows if r.status in (DRAFT, PENDING) and r.version > floor), None)


def draft_changed(record: AgentVersionRecord) -> DraftChanged:
    """The refusal naming who last changed the version: its approver once it is published."""
    if record.published_at is not None:
        return DraftChanged(record.approved_by, record.published_at)
    return DraftChanged(record.changed_by, record.changed_at)


def _already_holds(
    current: AgentVersionRecord, definition: dict[str, Any], base_sha256: str | None
) -> bool:
    """Whether a draft edited from ``base_sha256`` already holds ``definition``, so there is
    nothing to write. ``DraftChanged`` when it holds neither that nor the base."""
    if base_sha256 is None or current.base_sha256 == base_sha256:
        return False
    if current.base_sha256 == canonical_sha256(definition):
        return True
    raise draft_changed(current)


def _require_draft(current: AgentVersionRecord, base_sha256: str | None = None) -> None:
    """Refuse an edit of a version that is not a draft, in the words that say what to do."""
    if current.status == DRAFT:
        return
    if current.status == PENDING:
        raise WaitingForApproval()
    if base_sha256 is not None and current.base_sha256 != base_sha256:
        raise draft_changed(current)
    raise _wrong_status(current.agent_id, current.version, current.status, DRAFT)


def _check_submit(current: AgentVersionRecord, base_sha256: str | None) -> None:
    if current.status == PENDING:
        raise WaitingForApproval("This change is already waiting for approval.")
    if current.status != DRAFT:
        raise _wrong_status(current.agent_id, current.version, current.status, DRAFT)
    if base_sha256 is not None and current.base_sha256 != base_sha256:
        raise draft_changed(current)


def _check_replaces(
    current: AgentVersionRecord | None, named: AgentVersionRecord | None, replaces: Replaces
) -> None:
    """Refuse to replace an open version other than the one the person was shown.
    ``named`` is that version as it is now; it is no longer open when ``current`` is not it."""
    if current is None or current.version != replaces.version:
        moved = current or named
        raise DraftChanged(None, None) if moved is None else draft_changed(moved)
    if current.base_sha256 != replaces.base_sha256:
        raise draft_changed(current)


def _wrong_status(agent_id: str, version: int, status: str, wanted: str) -> AgentStoreError:
    return AgentStoreError(
        f"agent '{agent_id}' version {version} is {status}; this change needs {wanted}"
    )


def check_pending(
    record: AgentVersionRecord | None, agent_id: str, version: int
) -> AgentVersionRecord:
    """The version, when it is waiting for approval; else the refusal a publish gives."""
    if record is None:
        raise _no_such(agent_id, version)
    if record.status != PENDING:
        raise _wrong_status(agent_id, version, record.status, PENDING)
    return record


# --- Postgres -----------------------------------------------------------------

_COLUMNS = (
    "tenant_id, agent_id, version, status, definition, created_by, created_at, "
    "submitted_by, submitted_at, approved_by, published_at, definition_sha256, changed_at, "
    "changed_by"
)
_COLUMN_NAMES = [c.strip() for c in _COLUMNS.split(",")]
_AGENT_COLUMNS = "tenant_id, agent_id, created_by, created_at"


def _record(row) -> AgentVersionRecord:
    return AgentVersionRecord(**dict(zip(_COLUMN_NAMES, row)))


class PostgresAgentStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def published(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> AgentVersion | None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"""
                SELECT {_COLUMNS} FROM agent_versions
                WHERE tenant_id = %s AND agent_id = %s AND status = 'published'
                """,
                (tenant_id, agent_id),
            )
            row = await cur.fetchone()
        return None if row is None else _record(row).agent()

    async def published_all(self, tenant_id: str, conn: Any = None) -> dict[str, AgentVersion]:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            return await self._published_set(db, tenant_id)

    async def _published_set(self, conn, tenant_id: str) -> dict[str, AgentVersion]:
        cur = await conn.execute(
            f"""
            SELECT {_COLUMNS} FROM agent_versions
            WHERE tenant_id = %s AND status = 'published'
            ORDER BY agent_id
            """,
            (tenant_id,),
        )
        agents = [_record(row).agent() for row in await cur.fetchall()]
        return {agent.agent_id: agent for agent in agents}

    async def get_version(
        self, tenant_id: str, agent_id: str, version: int, conn: Any = None
    ) -> AgentVersionRecord | None:
        async with joined_transaction(self._pool, tenant_id, conn) as joined:
            return await self._get(joined, tenant_id, agent_id, version)

    async def _get(
        self, conn, tenant_id: str, agent_id: str, version: int
    ) -> AgentVersionRecord | None:
        cur = await conn.execute(
            f"""
            SELECT {_COLUMNS} FROM agent_versions
            WHERE tenant_id = %s AND agent_id = %s AND version = %s
            """,
            (tenant_id, agent_id, version),
        )
        row = await cur.fetchone()
        return None if row is None else _record(row)

    async def versions(self, tenant_id: str, agent_id: str) -> list[AgentVersionRecord]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                SELECT {_COLUMNS} FROM agent_versions
                WHERE tenant_id = %s AND agent_id = %s
                ORDER BY version DESC
                """,
                (tenant_id, agent_id),
            )
            return [_record(row) for row in await cur.fetchall()]

    async def open_versions(self, tenant_id: str, since: datetime) -> list[AgentVersionRecord]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                SELECT {_COLUMNS} FROM agent_versions
                WHERE tenant_id = %s AND status IN ('draft', 'pending') AND changed_at >= %s
                ORDER BY agent_id, version
                """,
                (tenant_id, since),
            )
            return [_record(row) for row in await cur.fetchall()]

    async def touch_open_versions(
        self,
        tenant_id: str,
        agent_id: str,
        page_ids: set[str],
        conn: Any = None,
        changed_by: str | None = None,
    ) -> None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            cur = await db.execute(
                f"""
                SELECT {_COLUMNS} FROM agent_versions
                WHERE tenant_id = %s AND agent_id = %s AND status IN ('draft', 'pending')
                """,
                (tenant_id, agent_id),
            )
            for record in [_record(row) for row in await cur.fetchall()]:
                if _grants_a_page(record, page_ids):
                    await db.execute(
                        """
                        UPDATE agent_versions SET changed_at = now(), changed_by = %s
                        WHERE tenant_id = %s AND agent_id = %s AND version = %s
                          AND status IN ('draft', 'pending')
                        """,
                        (changed_by, tenant_id, agent_id, record.version),
                    )

    async def get_agent(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> AgentRecord | None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"SELECT {_AGENT_COLUMNS} FROM agents WHERE tenant_id = %s AND agent_id = %s",
                (tenant_id, agent_id),
            )
            row = await cur.fetchone()
        return None if row is None else AgentRecord(*row)

    async def list_agents(self, tenant_id: str) -> list[AgentRecord]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_AGENT_COLUMNS} FROM agents WHERE tenant_id = %s ORDER BY agent_id",
                (tenant_id,),
            )
            return [AgentRecord(*row) for row in await cur.fetchall()]

    async def summaries(self, tenant_id: str) -> list[AgentSummary]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                """
                SELECT a.agent_id, a.created_by, a.created_at,
                       COALESCE(live.definition, latest.definition) ->> 'name',
                       COALESCE(live.definition, latest.definition) ->> 'description',
                       live.version, live.published_at, latest.version, latest.status,
                       COALESCE(latest.submitted_by, latest.created_by), latest.changed_at
                FROM agents a
                LEFT JOIN agent_versions live ON live.tenant_id = a.tenant_id
                     AND live.agent_id = a.agent_id AND live.status = 'published'
                LEFT JOIN LATERAL (
                    SELECT v.* FROM agent_versions v
                    WHERE v.tenant_id = a.tenant_id AND v.agent_id = a.agent_id
                      AND v.status IN ('draft', 'pending')
                      AND v.version > COALESCE(live.version, 0)
                    ORDER BY v.version DESC LIMIT 1
                ) latest ON true
                WHERE a.tenant_id = %s
                ORDER BY a.agent_id
                """,
                (tenant_id,),
            )
            return [
                AgentSummary(*row[:3], row[3] or row[0], row[4] or "", *row[5:])
                for row in await cur.fetchall()
            ]

    async def create_agent(
        self,
        tenant_id: str,
        agent_id: str,
        definition: dict[str, Any],
        created_by: str,
        conn: Any = None,
    ) -> AgentVersionRecord:
        stored = _validated(agent_id, definition)
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                """
                INSERT INTO agents (tenant_id, agent_id, created_by) VALUES (%s, %s, %s)
                ON CONFLICT (tenant_id, agent_id) DO NOTHING
                RETURNING agent_id
                """,
                (tenant_id, agent_id, created_by),
            )
            if await cur.fetchone() is None:
                raise AgentStoreError(f"agent '{agent_id}' already exists")
            cur = await db.execute(
                f"""
                INSERT INTO agent_versions (tenant_id, agent_id, version, status, definition,
                                            created_by, changed_by)
                VALUES (%s, %s, 1, 'draft', %s, %s, %s)
                RETURNING {_COLUMNS}
                """,
                (tenant_id, agent_id, Jsonb(stored), created_by, created_by),
            )
            return _record(await cur.fetchone())

    async def create_draft(
        self,
        tenant_id: str,
        agent_id: str,
        created_by: str,
        from_version: int | None = None,
        conn: Any = None,
    ) -> AgentVersionRecord:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            cur = await db.execute(
                f"""
                INSERT INTO agent_versions (tenant_id, agent_id, version, status, definition,
                                            created_by, changed_by)
                SELECT %s, %s,
                       (SELECT COALESCE(MAX(version), 0) + 1 FROM agent_versions
                        WHERE tenant_id = %s AND agent_id = %s),
                       'draft', definition, %s, %s
                FROM agent_versions
                WHERE tenant_id = %s AND agent_id = %s
                  AND CASE WHEN %s::integer IS NULL THEN status = 'published'
                           ELSE version = %s::integer END
                RETURNING {_COLUMNS}
                """,
                (
                    tenant_id,
                    agent_id,
                    tenant_id,
                    agent_id,
                    created_by,
                    created_by,
                    tenant_id,
                    agent_id,
                    from_version,
                    from_version,
                ),
            )
            row = await cur.fetchone()
            if row is None:
                if from_version is None:
                    raise AgentStoreError(f"agent '{agent_id}' has no published version to copy")
                raise _no_such(agent_id, from_version)
            return _record(row)

    async def open_draft(
        self,
        tenant_id: str,
        agent_id: str,
        created_by: str,
        from_version: int | None = None,
        conn: Any = None,
        replaces: Replaces | None = None,
    ) -> tuple[AgentVersionRecord, bool]:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            cur = await db.execute(
                f"""
                SELECT {_COLUMNS} FROM agent_versions
                WHERE tenant_id = %s AND agent_id = %s AND status IN ('draft', 'pending')
                  AND version > COALESCE(
                    (SELECT MAX(version) FROM agent_versions
                     WHERE tenant_id = %s AND agent_id = %s AND status = 'published'), 0)
                ORDER BY version DESC LIMIT 1
                """,
                (tenant_id, agent_id, tenant_id, agent_id),
            )
            row = await cur.fetchone()
            current = None if row is None else _record(row)
            if replaces is not None:
                named = await self._get(db, tenant_id, agent_id, replaces.version)
                _check_replaces(current, named, replaces)
            elif current is not None:
                return current, False
            return await self.create_draft(
                tenant_id, agent_id, created_by, from_version, conn=db
            ), True

    async def replace_draft(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        definition: dict[str, Any],
        conn: Any = None,
        changed_by: str | None = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        stored = _validated(agent_id, definition)
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            current = await self._get(db, tenant_id, agent_id, version)
            if current is None:
                raise _no_such(agent_id, version)
            _require_draft(current, base_sha256)
            if _already_holds(current, stored, base_sha256):
                return current
            cur = await db.execute(
                f"""
                UPDATE agent_versions SET definition = %s, changed_at = now(), changed_by = %s
                WHERE tenant_id = %s AND agent_id = %s AND version = %s AND status = 'draft'
                RETURNING {_COLUMNS}
                """,
                (Jsonb(stored), changed_by, tenant_id, agent_id, version),
            )
            return await self._moved(db, cur, tenant_id, agent_id, version, DRAFT)

    async def update_draft(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        change: Callable[[AgentVersionRecord], dict[str, Any]],
        conn: Any = None,
        changed_by: str | None = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            current = await self._get(db, tenant_id, agent_id, version)
            if current is None:
                raise _no_such(agent_id, version)
            _require_draft(current, base_sha256)
            return await self.replace_draft(
                tenant_id,
                agent_id,
                version,
                change(current),
                conn=db,
                changed_by=changed_by,
                base_sha256=base_sha256,
            )

    async def submit(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        submitted_by: str,
        conn: Any = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            target = await self._get(db, tenant_id, agent_id, version)
            if target is None:
                raise _no_such(agent_id, version)
            _check_submit(target, base_sha256)
            cur = await db.execute(
                f"""
                UPDATE agent_versions
                SET status = 'pending', submitted_by = %s, submitted_at = now(), changed_at = now(),
                    changed_by = %s, definition_sha256 = %s
                WHERE tenant_id = %s AND agent_id = %s AND version = %s AND status = 'draft'
                  AND definition = %s
                RETURNING {_COLUMNS}
                """,
                (
                    submitted_by,
                    submitted_by,
                    canonical_sha256(target.definition),
                    tenant_id,
                    agent_id,
                    version,
                    Jsonb(target.definition),
                ),
            )
            return await self._moved(db, cur, tenant_id, agent_id, version, DRAFT)

    async def withdraw(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        conn: Any = None,
        changed_by: str | None = None,
    ) -> AgentVersionRecord:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            cur = await db.execute(
                f"""
                UPDATE agent_versions
                SET status = 'draft', definition_sha256 = NULL, changed_at = now(),
                    changed_by = %s
                WHERE tenant_id = %s AND agent_id = %s AND version = %s AND status = 'pending'
                RETURNING {_COLUMNS}
                """,
                (changed_by, tenant_id, agent_id, version),
            )
            return await self._moved(db, cur, tenant_id, agent_id, version, PENDING)

    async def publish(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        approved_by: str,
        reviewed_sha256: str | None = None,
        conn: Any = None,
    ) -> AgentVersionRecord:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await self._lock(db, tenant_id)
            target = await self._get(db, tenant_id, agent_id, version)
            if target is None:
                raise _no_such(agent_id, version)
            if target.status != PENDING:
                raise _wrong_status(agent_id, version, target.status, PENDING)
            if reviewed_sha256 is not None and target.definition_sha256 != reviewed_sha256:
                raise version_changed(agent_id, version)
            cur = await db.execute(
                f"""
                SELECT {_COLUMNS} FROM agent_versions
                WHERE tenant_id = %s AND agent_id = %s AND status = 'published'
                """,
                (tenant_id, agent_id),
            )
            current = await cur.fetchone()
            if current is not None and version < _record(current).version:
                raise _stale(agent_id, version, _record(current).version)
            check_publish(await self._published_set(db, tenant_id), target.agent())
            await db.execute(
                """
                UPDATE agent_versions SET status = 'superseded'
                WHERE tenant_id = %s AND agent_id = %s AND status = 'published'
                """,
                (tenant_id, agent_id),
            )
            cur = await db.execute(
                f"""
                UPDATE agent_versions
                SET status = 'published', approved_by = %s, published_at = now()
                WHERE tenant_id = %s AND agent_id = %s AND version = %s AND status = 'pending'
                  AND definition_sha256 = %s
                RETURNING {_COLUMNS}
                """,
                (approved_by, tenant_id, agent_id, version, target.definition_sha256),
            )
            row = await cur.fetchone()
            if row is None:
                # Cannot happen under the tenant lock; refuse rather than assume.
                raise version_changed(agent_id, version)
            return _record(row)

    async def import_agents(
        self, tenant_id: str, agents: dict[str, AgentVersion], imported_by: str = IMPORT_USER
    ) -> ImportResult:
        result = ImportResult()
        for agent_id in agents:
            check_agent_id(agent_id)
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await self._lock(conn, tenant_id)
            cur = await conn.execute(
                "SELECT agent_id FROM agents WHERE tenant_id = %s", (tenant_id,)
            )
            existing = {row[0] for row in await cur.fetchall()}
            new = {aid: a for aid, a in agents.items() if aid not in existing}
            result.skipped = [aid for aid in agents if aid in existing]
            published = await self._published_set(conn, tenant_id)
            check_front_doors({**published, **new})
            for agent_id, agent in new.items():
                await conn.execute(
                    "INSERT INTO agents (tenant_id, agent_id, created_by) VALUES (%s, %s, %s)",
                    (tenant_id, agent_id, imported_by),
                )
                definition = agent_definition(agent)
                await conn.execute(
                    """
                    INSERT INTO agent_versions (tenant_id, agent_id, version, status, definition,
                                                created_by, approved_by, published_at,
                                                definition_sha256)
                    VALUES (%s, %s, 1, 'published', %s, %s, %s, now(), %s)
                    """,
                    (
                        tenant_id,
                        agent_id,
                        Jsonb(definition),
                        imported_by,
                        imported_by,
                        canonical_sha256(definition),
                    ),
                )
                # In the same transaction: an agent is never imported without its record.
                await insert_event(conn, import_event(tenant_id, agent_id, definition, imported_by))
                result.imported.append(agent_id)
        return result

    # --- helpers -------------------------------------------------------------

    @staticmethod
    async def _lock(conn, tenant_id: str) -> None:
        """Serialise the writes that read or change a tenant's published set.

        The lock is held to the end of the transaction. An advisory lock is
        used because the app role has no UPDATE on ``agents`` for ``FOR UPDATE``.
        """
        await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (tenant_id,))

    async def _moved(
        self, conn, cur, tenant_id: str, agent_id: str, version: int, wanted: str
    ) -> AgentVersionRecord:
        """The row an UPDATE returned, or the reason it matched nothing."""
        row = await cur.fetchone()
        if row is not None:
            return _record(row)
        current = await self._get(conn, tenant_id, agent_id, version)
        if current is None:
            raise _no_such(agent_id, version)
        raise _wrong_status(agent_id, version, current.status, wanted)


# --- In memory ----------------------------------------------------------------


class InMemoryAgentStore:
    """The same lifecycle in memory, for tests. It mirrors the database trigger."""

    def __init__(
        self, audit: AuditStore | None = None, clock: Callable[[], datetime] | None = None
    ) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))
        self._agents: dict[tuple[str, str], list[AgentVersionRecord]] = {}
        # The Postgres store writes audit rows in its own transaction; this stands in.
        self._audit = audit

    @classmethod
    def seeded(cls, *configs: AgentsConfig, by: str = IMPORT_USER) -> InMemoryAgentStore:
        """A store with every agent of each parsed config published at its own version number."""
        store = cls()
        for config in configs:
            now = datetime.now(UTC)
            for agent in config.agents.values():
                store._agents[(config.tenant_id, agent.agent_id)] = [
                    AgentVersionRecord(
                        tenant_id=config.tenant_id,
                        agent_id=agent.agent_id,
                        version=agent.version,
                        status=PUBLISHED,
                        definition=agent_definition(agent),
                        created_by=by,
                        created_at=now,
                        approved_by=by,
                        published_at=now,
                        definition_sha256=canonical_sha256(agent_definition(agent)),
                    )
                ]
        return store

    def snapshot(self) -> dict[tuple[str, str], list[AgentVersionRecord]]:
        """The rows as they are now, for ``InMemoryUnitOfWork`` (records are immutable)."""
        return {key: list(rows) for key, rows in self._agents.items()}

    def restore(self, state: dict[tuple[str, str], list[AgentVersionRecord]]) -> None:
        self._agents = {key: list(rows) for key, rows in state.items()}

    # Test hooks. They skip the lifecycle and the front-door check on purpose.

    def set_published_unchecked(
        self, tenant_id: str, agent_id: str, definition: dict[str, Any] | None
    ) -> None:
        """Replace an agent's published definition, or remove its published version with None."""
        rows = self._agents.setdefault((tenant_id, agent_id), [])
        for i, row in enumerate(rows):
            if row.status == PUBLISHED:
                if definition is None:
                    rows[i] = replace(row, status=SUPERSEDED)
                else:
                    stored = _without_version(definition)
                    rows[i] = replace(
                        row, definition=stored, definition_sha256=canonical_sha256(stored)
                    )
                return
        if definition is not None:
            now = self._clock()
            rows.append(
                AgentVersionRecord(
                    tenant_id,
                    agent_id,
                    max((r.version for r in rows), default=0) + 1,
                    PUBLISHED,
                    _without_version(definition),
                    IMPORT_USER,
                    now,
                    approved_by=IMPORT_USER,
                    published_at=now,
                    definition_sha256=canonical_sha256(_without_version(definition)),
                )
            )

    # reads

    def _rows(self, tenant_id: str, agent_id: str) -> list[AgentVersionRecord]:
        return self._agents.get((tenant_id, agent_id), [])

    def _find(self, tenant_id: str, agent_id: str, version: int) -> AgentVersionRecord:
        for row in self._rows(tenant_id, agent_id):
            if row.version == version:
                return row
        raise _no_such(agent_id, version)

    def _set(self, row: AgentVersionRecord, **changes: Any) -> AgentVersionRecord:
        """Apply a change as the database trigger would allow it."""
        if row.status in (PUBLISHED, SUPERSEDED):
            only_status = set(changes) == {"status"}
            if not (only_status and (row.status, changes["status"]) in ALLOWED_MOVES):
                raise AgentStoreError(f"a {row.status} version is immutable")
        if "definition_sha256" in changes and (row.status, changes.get("status")) not in (
            (DRAFT, PENDING),
            (PENDING, DRAFT),
        ):
            raise AgentStoreError(
                "the definition hash changes only when a version is submitted or withdrawn"
            )
        if "status" in changes and (row.status, changes["status"]) not in ALLOWED_MOVES:
            raise AgentStoreError(f"{row.status} -> {changes['status']} is not allowed")
        if "definition" in changes and row.status != DRAFT:
            raise AgentStoreError("the definition changes only while a version is a draft")
        new = replace(row, **changes)
        rows = self._agents[(row.tenant_id, row.agent_id)]
        rows[rows.index(row)] = new
        return new

    async def published(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> AgentVersion | None:
        for row in self._rows(tenant_id, agent_id):
            if row.status == PUBLISHED:
                return row.agent()
        return None

    async def published_all(self, tenant_id: str, conn: Any = None) -> dict[str, AgentVersion]:
        found = {}
        for (tenant, agent_id), rows in sorted(self._agents.items()):
            if tenant == tenant_id:
                for row in rows:
                    if row.status == PUBLISHED:
                        found[agent_id] = row.agent()
        return found

    async def get_version(
        self, tenant_id: str, agent_id: str, version: int, conn: Any = None
    ) -> AgentVersionRecord | None:
        try:
            return self._find(tenant_id, agent_id, version)
        except AgentStoreError:
            return None

    async def versions(self, tenant_id: str, agent_id: str) -> list[AgentVersionRecord]:
        return sorted(self._rows(tenant_id, agent_id), key=lambda r: -r.version)

    async def open_versions(self, tenant_id: str, since: datetime) -> list[AgentVersionRecord]:
        return [
            row
            for (tenant, _), rows in sorted(self._agents.items())
            if tenant == tenant_id
            for row in sorted(rows, key=lambda r: r.version)
            if row.status in (DRAFT, PENDING) and row.changed_at and row.changed_at >= since
        ]

    async def touch_open_versions(
        self,
        tenant_id: str,
        agent_id: str,
        page_ids: set[str],
        conn: Any = None,
        changed_by: str | None = None,
    ) -> None:
        for row in list(self._rows(tenant_id, agent_id)):
            if row.status in (DRAFT, PENDING) and _grants_a_page(row, page_ids):
                self._set(row, changed_at=self._clock(), changed_by=changed_by)

    async def get_agent(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> AgentRecord | None:
        rows = self._rows(tenant_id, agent_id)
        if not rows:
            return None
        # The agent's creator is the creator of its first version, as in the database.
        first = min(rows, key=lambda r: r.version)
        return AgentRecord(tenant_id, agent_id, first.created_by, first.created_at)

    async def list_agents(self, tenant_id: str) -> list[AgentRecord]:
        found = [await self.get_agent(t, a) for t, a in sorted(self._agents) if t == tenant_id]
        return [record for record in found if record is not None]

    async def summaries(self, tenant_id: str) -> list[AgentSummary]:
        found = []
        for agent in await self.list_agents(tenant_id):
            rows = await self.versions(tenant_id, agent.agent_id)
            live, latest = live_version(rows), open_version(rows)
            shown = (live or latest).definition if live or latest else {}
            found.append(
                AgentSummary(
                    agent.agent_id,
                    agent.created_by,
                    agent.created_at,
                    shown.get("name") or agent.agent_id,
                    shown.get("description") or "",
                    live.version if live else None,
                    live.published_at if live else None,
                    latest.version if latest else None,
                    latest.status if latest else None,
                    (latest.submitted_by or latest.created_by) if latest else None,
                    latest.changed_at if latest else None,
                )
            )
        return found

    # writes

    def _add(
        self, tenant_id: str, agent_id: str, definition: dict[str, Any], created_by: str
    ) -> AgentVersionRecord:
        rows = self._agents[(tenant_id, agent_id)]
        now = self._clock()
        row = AgentVersionRecord(
            tenant_id,
            agent_id,
            max((r.version for r in rows), default=0) + 1,
            DRAFT,
            _without_version(definition),
            created_by,
            now,
            changed_at=now,
            changed_by=created_by,
        )
        rows.append(row)
        return row

    async def create_agent(
        self,
        tenant_id: str,
        agent_id: str,
        definition: dict[str, Any],
        created_by: str,
        conn: Any = None,
    ) -> AgentVersionRecord:
        stored = _validated(agent_id, definition)
        if (tenant_id, agent_id) in self._agents:
            raise AgentStoreError(f"agent '{agent_id}' already exists")
        self._agents[(tenant_id, agent_id)] = []
        return self._add(tenant_id, agent_id, stored, created_by)

    async def create_draft(
        self,
        tenant_id: str,
        agent_id: str,
        created_by: str,
        from_version: int | None = None,
        conn: Any = None,
    ) -> AgentVersionRecord:
        if from_version is not None:
            source = self._find(tenant_id, agent_id, from_version)
        else:
            published = [r for r in self._rows(tenant_id, agent_id) if r.status == PUBLISHED]
            if not published:
                raise AgentStoreError(f"agent '{agent_id}' has no published version to copy")
            source = published[0]
        return self._add(tenant_id, agent_id, source.definition, created_by)

    async def open_draft(
        self,
        tenant_id: str,
        agent_id: str,
        created_by: str,
        from_version: int | None = None,
        conn: Any = None,
        replaces: Replaces | None = None,
    ) -> tuple[AgentVersionRecord, bool]:
        rows = await self.versions(tenant_id, agent_id)
        current = open_version(rows)
        if replaces is not None:
            named = next((r for r in rows if r.version == replaces.version), None)
            _check_replaces(current, named, replaces)
        elif current is not None:
            return current, False
        return await self.create_draft(tenant_id, agent_id, created_by, from_version), True

    async def replace_draft(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        definition: dict[str, Any],
        conn: Any = None,
        changed_by: str | None = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        stored = _validated(agent_id, definition)
        row = self._find(tenant_id, agent_id, version)
        _require_draft(row, base_sha256)
        if _already_holds(row, stored, base_sha256):
            return row
        return self._set(row, definition=stored, changed_at=self._clock(), changed_by=changed_by)

    async def update_draft(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        change: Callable[[AgentVersionRecord], dict[str, Any]],
        conn: Any = None,
        changed_by: str | None = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        row = self._find(tenant_id, agent_id, version)
        _require_draft(row, base_sha256)
        return await self.replace_draft(
            tenant_id,
            agent_id,
            version,
            change(row),
            changed_by=changed_by,
            base_sha256=base_sha256,
        )

    async def submit(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        submitted_by: str,
        conn: Any = None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        row = self._find(tenant_id, agent_id, version)
        _check_submit(row, base_sha256)
        return self._set(
            row,
            status=PENDING,
            submitted_by=submitted_by,
            submitted_at=self._clock(),
            definition_sha256=canonical_sha256(row.definition),
            changed_at=self._clock(),
            changed_by=submitted_by,
        )

    async def withdraw(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        conn: Any = None,
        changed_by: str | None = None,
    ) -> AgentVersionRecord:
        row = self._find(tenant_id, agent_id, version)
        if row.status != PENDING:
            raise _wrong_status(agent_id, version, row.status, PENDING)
        return self._set(
            row,
            status=DRAFT,
            definition_sha256=None,
            changed_at=self._clock(),
            changed_by=changed_by,
        )

    async def publish(
        self,
        tenant_id: str,
        agent_id: str,
        version: int,
        approved_by: str,
        reviewed_sha256: str | None = None,
        conn: Any = None,
    ) -> AgentVersionRecord:
        row = self._find(tenant_id, agent_id, version)
        if row.status != PENDING:
            raise _wrong_status(agent_id, version, row.status, PENDING)
        if reviewed_sha256 is not None and row.definition_sha256 != reviewed_sha256:
            raise version_changed(agent_id, version)
        for other in self._rows(tenant_id, agent_id):
            if other.status == PUBLISHED and row.version < other.version:
                raise _stale(agent_id, row.version, other.version)
        check_publish(await self.published_all(tenant_id), row.agent())
        for other in self._rows(tenant_id, agent_id):
            if other.status == PUBLISHED:
                self._set(other, status=SUPERSEDED)
        return self._set(
            self._find(tenant_id, agent_id, version),
            status=PUBLISHED,
            approved_by=approved_by,
            published_at=self._clock(),
        )

    async def import_agents(
        self, tenant_id: str, agents: dict[str, AgentVersion], imported_by: str = IMPORT_USER
    ) -> ImportResult:
        result = ImportResult()
        for agent_id in agents:
            check_agent_id(agent_id)
        new = {aid: a for aid, a in agents.items() if (tenant_id, aid) not in self._agents}
        result.skipped = [aid for aid in agents if aid not in new]
        check_front_doors({**await self.published_all(tenant_id), **new})
        now = self._clock()
        for agent_id, agent in new.items():
            definition = agent_definition(agent)
            self._agents[(tenant_id, agent_id)] = [
                AgentVersionRecord(
                    tenant_id,
                    agent_id,
                    1,
                    PUBLISHED,
                    definition,
                    imported_by,
                    now,
                    approved_by=imported_by,
                    published_at=now,
                    definition_sha256=canonical_sha256(definition),
                )
            ]
            if self._audit is not None:
                await self._audit.record(import_event(tenant_id, agent_id, definition, imported_by))
            result.imported.append(agent_id)
        return result


def seeded_agent_store(*configs: AgentsConfig) -> InMemoryAgentStore:
    """The in-memory store the tests use: every agent of the configs, published."""
    return InMemoryAgentStore.seeded(*configs)


# --- What the runtime needs at startup ---------------------------------------


async def with_published_agents(store: AgentStore, config: AgentsConfig) -> AgentsConfig:
    """The tenant's config with ``agents`` replaced by its published set.

    The tenant's settings stay as the tenants table has them. Code that walks a
    tenant's agents (grant checks, index schedules, the embedder check) reads
    this view, so none of it reads the YAML ``agents`` section.
    """
    return replace(config, agents=await store.published_all(config.tenant_id))


async def published_tenants(store: AgentStore, tenants: TenantsConfig) -> TenantsConfig:
    """Every tenant's config with its published agents (see ``with_published_agents``)."""
    return TenantsConfig(
        {tid: await with_published_agents(store, config) for tid, config in tenants.tenants.items()}
    )


async def startup_agent_failure(store: AgentStore, tenants: TenantsConfig) -> str | None:
    """A message when a tenant's routing names an agent that cannot answer there.

    ``default_agent`` and ``channels`` live in the tenants table and name agents,
    so a process that would route a message to an unpublished agent must not
    start. Neither may it start when a channel is mapped to an agent whose published
    audience leaves that channel out, because every mention there would be refused.
    The message names the tenant and the agent.
    """
    problems = []
    for tenant_id, config in tenants.tenants.items():
        published = await store.published_all(tenant_id)
        # A tenant installed from Slack has no default agent yet: the gateway answers
        # its messages with the fixed not-set-up reply, so there is nothing to check.
        named = [] if config.default_agent is None else [("default_agent", config.default_agent)]
        named += [(f"channel '{channel}'", agent) for channel, agent in config.channels.items()]
        for label, agent_id in named:
            if agent_id not in published:
                problems.append(
                    f"tenant '{tenant_id}': {label} names agent '{agent_id}', which has no "
                    "published version. Run `uv run python -m agentos.agent_store import` "
                    "or publish it."
                )
        problems += [
            f"tenant '{tenant_id}': {problem}"
            for problem in channel_audience_problems(config.channels, published)
        ]
    return "\n".join(problems) or None


# --- One-time import ----------------------------------------------------------


async def run_import() -> int:
    from agentos.config import load_settings, load_tenants_config

    settings = load_settings()
    tenants = load_tenants_config(settings.config_path)
    pool = AsyncConnectionPool(settings.require("database_url"), open=False, **settings.pool_args())
    await pool.open()
    failed = False
    try:
        store = PostgresAgentStore(pool)
        for tenant_id, config in tenants.tenants.items():
            try:
                result = await store.import_agents(tenant_id, config.agents)
            except ConfigError as err:
                print(f"tenant '{tenant_id}': import refused: {err}")
                failed = True
                continue
            for agent_id in result.imported:
                print(f"tenant '{tenant_id}': imported agent '{agent_id}' as version 1")
            for agent_id in result.skipped:
                print(f"tenant '{tenant_id}': skipped agent '{agent_id}', already in the database")
    finally:
        await pool.close()
    return 1 if failed else 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage the agents stored in the database.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "import",
        help="insert each YAML agent that is not in the database yet as a published version 1",
    )
    parser.parse_args()
    sys.exit(asyncio.run(run_import()))


if __name__ == "__main__":
    main()
