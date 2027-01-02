"""Every served tenant's nightly schedules, ensured with no operator step.

The worker ensures each tenant's retention (04:00 UTC), creator-access (05:00 UTC),
Slack directory (06:00 UTC) and findings (07:00 UTC) schedules, where systems can be connected
the look at those (02:00 UTC), and one index schedule (03:00 UTC) per wanted scope
(``knowledge.wanted``): at start-up for every served tenant, and on the directory cadence for a tenant the sync just
admitted, a reinstall brought back, or whose wanted scopes changed. The same pass reads
newly chosen content and deletes what nothing wants any more (``knowledge.reading``). Each apply is create-or-update
(the modules' own helpers), so a pass that runs twice changes nothing the second time,
and a pass that stopped half-way converges on the next one.

A tenant's failure is logged with its ID and retried on the next pass; it never stops
the worker, another tenant, or serving the tenant. An unchanged tenant causes no
schedule call: the pass compares a fingerprint of its wanted scopes. A disabled
(uninstalled) tenant's schedules are left as they are — its runs already end cleanly
(D-39) — and a reinstall re-ensures. The ``--schedule`` commands
of the index, retention and creator-access modules remain as a manual repair.

The schedules of the work agents do by themselves (``trigger_schedules``) are kept by the same
pass but apart from the nightly ones, so neither holds the other back. A pass lists the existing
schedules at most once, whatever it has to do.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime

from temporalio.client import Client

from agentos.agent_store import AgentStore
from agentos.config import AgentsConfig
from agentos.creator_access import apply_schedule as apply_creator_access_schedule
from agentos.grant_picks import GrantPickStore, InMemoryGrantPickStore
from agentos.index_knowledge import apply_drive_schedules, schedule_ids
from agentos.index_knowledge import apply_schedules as apply_index_schedules
from agentos.knowledge.reading import ScopeReading
from agentos.knowledge.wanted import Wanted, wanted_scopes
from agentos.retention import apply_schedule as apply_retention_schedule
from agentos.slack_directory import SlackDirectoryStore
from agentos.slack_directory import apply_schedule as apply_slack_directory_schedule
from agentos.system_check import apply_schedule as apply_system_check_schedule
from agentos.tenants import TenantRegistry
from agentos.trigger_schedules import Listing, TriggerSchedules
from agentos.weekly_findings import apply_schedule as apply_findings_schedule

log = logging.getLogger("agentos.schedules")


def scope_fingerprint(wanted: Wanted) -> tuple[tuple[str, str], ...]:
    """The tenant's wanted scopes and their roots, ordered, Notion and Drive together.

    Equal fingerprints mean the tenant's index schedules stand; a change that adds or drops
    no page or Drive grant (a prompt, an audience) causes no schedule call.
    """
    roots = dict(wanted.notion)
    roots.update({scope: grant.id for scope, grant in wanted.drive.items()})
    return tuple(sorted(roots.items()))


async def ensure_tenant_schedules(
    client: Client,
    agents: AgentsConfig,
    wanted: Wanted,
    directory: SlackDirectoryStore | None = None,
    systems: bool = False,
    existing: list[str] | None = None,
) -> None:
    """Apply one tenant's nightly schedules: retention, creator-access, findings, index per
    scope, the look at the tenant's own systems where ``systems`` can be connected, and the
    Slack directory's, which also starts a run now for a tenant with no names stored.

    Every apply is idempotent (create-or-update, stale index schedules deleted), so this
    converges to the wanted scopes however often it runs. Stored pages are not purged
    here; the reading step of the pass does that.
    """
    await apply_retention_schedule(client, agents.tenant_id)
    await apply_creator_access_schedule(client, agents.tenant_id)
    await apply_findings_schedule(client, agents.tenant_id)
    if systems:
        await apply_system_check_schedule(client, agents.tenant_id)
    await apply_index_schedules(client, agents, wanted=wanted, existing=existing)
    await apply_drive_schedules(client, agents, wanted, existing)
    # Last, so a failure above that is retried on every pass does not start a run each time.
    if directory is not None:
        await apply_slack_directory_schedule(client, agents.tenant_id, directory)


def _listed_once(client: Client) -> Listing:
    listed: list[str] | None = None

    async def listing() -> list[str]:
        nonlocal listed
        if listed is None:
            listed = await schedule_ids(client)
        return listed

    return listing


async def refresh_schedules_once(
    client: Client,
    registry: TenantRegistry,
    agents: AgentStore,
    ensured: dict[str, tuple[tuple[str, str], ...]],
    picks: GrantPickStore | None = None,
    reading: ScopeReading | None = None,
    directory: SlackDirectoryStore | None = None,
    systems: bool = False,
    triggers: TriggerSchedules | None = None,
) -> None:
    """One pass over the served tenants: ensure what is new or changed, skip the rest.

    A tenant with no recorded fingerprint (start-up, just admitted, reinstalled) gets
    every schedule kind; one whose wanted scopes changed gets its index schedules
    re-applied. ``ensured`` records each tenant's fingerprint only after its apply
    succeeded, so a failed tenant is tried again on the next pass. A tenant no longer
    served loses its record, so a reinstall re-ensures, and nothing of it is read or
    deleted. A tenant whose wanted scopes cannot be read is skipped whole: nothing is
    deleted on a partial answer. ``reading`` is None where content cannot be embedded.
    One tenant's failure is logged with its ID and never skips the rest.
    """
    picks = InMemoryGrantPickStore() if picks is None else picks
    now = reading.clock() if reading is not None else datetime.now(UTC)
    served = registry.tenants()
    listing = _listed_once(client)
    if triggers is not None:
        await triggers.refresh(client, registry, agents, listing)
    to_read: list[tuple[AgentsConfig, Wanted]] = []
    for tenant_id in list(ensured):
        if tenant_id not in served:
            del ensured[tenant_id]
    for tenant_id in served:
        try:
            config = registry.get(tenant_id).config
            wanted = await wanted_scopes(agents, picks, config, now)
        except Exception as err:  # noqa: BLE001 - one tenant never stops the pass
            log.error(
                "tenant_id=%s schedules not ensured error_type=%s", tenant_id, type(err).__name__
            )
            continue
        try:
            fingerprint = scope_fingerprint(wanted)
            if ensured.get(tenant_id) != fingerprint:
                there = await listing()
                if tenant_id in ensured:
                    await apply_index_schedules(client, config, wanted=wanted, existing=there)
                    await apply_drive_schedules(client, config, wanted, there)
                else:
                    await ensure_tenant_schedules(client, config, wanted, directory, systems, there)
                ensured[tenant_id] = fingerprint
                log.info("tenant_id=%s nightly schedules ensured", tenant_id)
        except Exception as err:  # noqa: BLE001 - one tenant never stops the pass
            log.error(
                "tenant_id=%s schedules not ensured error_type=%s", tenant_id, type(err).__name__
            )
        to_read.append((config, wanted))
    if reading is None:
        return

    async def reread(config: AgentsConfig) -> Wanted:
        return await wanted_scopes(agents, picks, config, reading.clock())

    await reading.run(client, to_read, reread)


async def run_schedule_refresh(
    client: Client,
    registry: TenantRegistry,
    agents: AgentStore,
    ensured: dict[str, tuple[tuple[str, str], ...]],
    interval_seconds: float,
    picks: GrantPickStore | None = None,
    reading: ScopeReading | None = None,
    directory: SlackDirectoryStore | None = None,
    systems: bool = False,
    triggers: TriggerSchedules | None = None,
) -> None:
    """Ensure schedules forever on the directory cadence. A failed pass is logged, not fatal."""
    while True:
        await asyncio.sleep(interval_seconds)
        try:
            await refresh_schedules_once(
                client, registry, agents, ensured, picks, reading, directory, systems, triggers
            )
        except Exception as err:  # noqa: BLE001 - the loop must outlive one failed pass
            log.error("schedule refresh failed: %s", type(err).__name__)
