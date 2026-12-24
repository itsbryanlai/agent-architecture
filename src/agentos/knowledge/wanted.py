"""Which scopes of a tenant are read: the one answer, used by the worker's pass that starts
and deletes reads and by the grant checks inside indexing, so what is started is what is
allowed. A search never uses it: an answer uses only the asking agent version's own grants.

Wanted are the grants of published agents, and those of draft or pending versions changed
within ``OPEN_VERSION_AGE``. For an open version a Notion page counts only when the agent
has a pick for it: the workspace's connection may see pages the creator cannot, so an ID
typed into a definition is never read before an admin approves it. A Drive grant counts as
it is (only what is shared with the workspace's address can be read).

An open version whose definition no longer parses is logged and left out, and the answer
says it is not complete.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from datetime import datetime, timedelta

from agentos.agent_store import AgentStore, with_published_agents
from agentos.config import AgentsConfig, DriveGrant
from agentos.grant_picks import GrantPickStore
from agentos.tenants import granted_drive_roots, granted_roots

log = logging.getLogger("agentos.knowledge.wanted")

OPEN_VERSION_AGE = timedelta(days=7)


@dataclass(frozen=True)
class Wanted:
    notion: dict[str, str]  # scope to root page ID
    drive: dict[str, DriveGrant]
    published: frozenset[str]  # the scopes a published agent grants
    complete: bool = True  # False: an open version was left out, so delete nothing

    def scopes(self) -> set[str]:
        return set(self.notion) | set(self.drive)


async def wanted_scopes(
    agents: AgentStore, picks: GrantPickStore, config: AgentsConfig, now: datetime
) -> Wanted:
    """The tenant's wanted scopes. A store that cannot be read raises: an empty answer means
    nothing is wanted, never that something could not be read."""
    tenant_id = config.tenant_id
    # Open versions first: one published between the two reads is then in both, not neither.
    open_versions = await agents.open_versions(tenant_id, now - OPEN_VERSION_AGE)
    published = await with_published_agents(agents, config)
    notion = granted_roots(published)
    drive = granted_drive_roots(published)
    approved = frozenset(notion) | frozenset(drive)
    chosen: dict[str, set[str]] | None = None
    complete = True
    for record in open_versions:
        try:
            agent = record.agent()
        except Exception as err:  # noqa: BLE001 - one version never stops the tenant
            complete = False
            log.error(
                "tenant_id=%s agent_id=%s version=%d definition not readable error_type=%s",
                tenant_id,
                record.agent_id,
                record.version,
                type(err).__name__,
            )
            continue
        version = replace(config, agents={record.agent_id: agent})
        pages = granted_roots(version)
        if pages:
            if chosen is None:
                chosen = await picks.for_tenant(tenant_id)
            for scope, root in pages.items():
                if root in chosen.get(record.agent_id, ()):
                    notion.setdefault(scope, root)
        for scope, grant in granted_drive_roots(version).items():
            drive.setdefault(scope, grant)
    return Wanted(notion, drive, approved, complete)
