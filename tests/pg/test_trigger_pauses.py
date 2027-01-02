"""Pausing and resuming what an agent does by itself, with its audit row in one transaction."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from agentos.agent_store import PostgresAgentStore
from agentos.audit import PostgresAuditStore
from agentos.config import TenantsConfig, parse_agents_config
from agentos.control import ControlPlane
from agentos.grant_checker import NotionGrantChecker
from agentos.members import PostgresMemberStore
from agentos.slack_client import FakeSlack
from agentos.trigger_store import PostgresTriggerStore
from agentos.unit_of_work import PostgresUnitOfWork
from tests.conftest import TEAM, agents_dict, make_fake_notion
from tests.helpers.console_harness import fake_slack_for
from tests.helpers.triggers import block, entry

ROOT = "U_ROOT"
NOW = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)


class FailingAudit(PostgresAuditStore):
    """The real store, whose next write fails when ``broken`` is set."""

    broken = False

    async def record(self, event, conn=None):
        if self.broken:
            raise RuntimeError("the audit row could not be written")
        return await super().record(event, conn=conn)


@pytest.mark.parametrize("change", ["pause", "resume"])
async def test_a_pause_or_resume_is_stored_with_its_audit_row_or_not_at_all(pool, tenant, change):
    """Fails if work stays paused or resumed although its audit row could not be written, or
    the retry leaves no row."""
    raw = agents_dict() | {"tenant_id": tenant, "admins": [ROOT]}
    audit, triggers = FailingAudit(pool), PostgresTriggerStore(pool)
    slack = FakeSlack(team_id=TEAM)
    plane = ControlPlane(
        PostgresAgentStore(pool),
        PostgresMemberStore(pool),
        audit,
        TenantsConfig.of(parse_agents_config(raw)),
        NotionGrantChecker(lambda tenant_id: make_fake_notion()),
        unit_of_work=PostgresUnitOfWork(pool),
        slack_for=fake_slack_for(slack),
        triggers=triggers,
        triggers_on=True,
    )
    added = await plane.add_agent(tenant, ROOT, "it-helper", block(entry()))
    await plane.submit_version(tenant, ROOT, "it-helper", 1)
    await plane.publish_version(tenant, ROOT, "it-helper", 1, acknowledge_widening=True)
    work = added.agent().triggers[0].trigger_id
    if change == "resume":
        await triggers.pause(tenant, "it-helper", work, "failures", NOW)

    async def reason():
        return (await triggers.state(tenant, "it-helper", work)).paused_reason

    act = {"pause": plane.pause_work, "resume": plane.resume_work}[change]
    before = await reason()
    audit.broken = True
    with pytest.raises(RuntimeError):
        await act(tenant, ROOT, "it-helper", work)
    assert await reason() == before

    audit.broken = False
    await act(tenant, ROOT, "it-helper", work)
    assert (await reason() is None) == (change == "resume")
    events = await audit.list(tenant)
    assert [e.target for e in events if e.kind == f"work_{change}"] == [work]
