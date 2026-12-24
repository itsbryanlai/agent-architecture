"""Two changes to one draft at the same moment, against the real lock."""

from __future__ import annotations

import asyncio

import pytest
from psycopg_pool import AsyncConnectionPool

from agentos.access_diff import AccessChanged
from agentos.agent_store import (
    AgentStoreError,
    DraftChanged,
    PostgresAgentStore,
    WaitingForApproval,
)
from agentos.audit import PostgresAuditStore, canonical_sha256
from agentos.config import TenantsConfig, parse_agents_config
from agentos.connectors.google_iam import DriveItem, FakeGoogleAccounts
from agentos.control import ControlPlane
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.grant_checker import NotionGrantChecker
from agentos.grant_picks import PickedObject, PostgresGrantPickStore
from agentos.members import PostgresMemberStore
from agentos.switches import PostgresSwitchStore
from agentos.unit_of_work import PostgresUnitOfWork
from tests.conftest import agents_dict, make_fake_notion
from tests.helpers.agents import helper_block
from tests.helpers.drive import DRIVE_DOC, DRIVE_SHEET, serve_sheet, sheet_definition
from tests.pg.conftest import TestDatabase

ROOT = "U_ROOT"


def drive_plane(pool, tenant: str) -> tuple[ControlPlane, FakeGoogleAccounts]:
    raw = agents_dict() | {"tenant_id": tenant, "admins": [ROOT]}
    google = FakeGoogleAccounts()
    plane = ControlPlane(
        PostgresAgentStore(pool),
        PostgresMemberStore(pool),
        PostgresAuditStore(pool),
        TenantsConfig.of(parse_agents_config(raw)),
        NotionGrantChecker(lambda tenant_id: make_fake_notion()),
        switches=PostgresSwitchStore(pool),
        unit_of_work=PostgresUnitOfWork(pool),
        drive=InMemoryDriveConnectionStore(),
        google=google,
        grant_picks=PostgresGrantPickStore(pool),
    )
    return plane, google


async def queued(conn, count: int) -> None:
    """Return once ``count`` transactions of this database wait for an advisory lock."""
    async with asyncio.timeout(10):
        while True:
            cur = await conn.execute(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
            )
            if (await cur.fetchone())[0] == count:
                return


@pytest.mark.parametrize(
    "first, second, refusal, status, prompt, grants",
    [
        (
            "submit",
            "edit",
            WaitingForApproval,
            "pending",
            "as created",
            {DRIVE_SHEET: ("name", "role")},
        ),
        ("edit", "submit", DraftChanged, "draft", "edited", {DRIVE_SHEET: ()}),
        (
            "add",
            "edit",
            DraftChanged,
            "draft",
            "as created",
            {DRIVE_SHEET: (), DRIVE_DOC: ()},
        ),
    ],
    ids=["submit then edit", "edit then submit", "add then edit"],
)
async def test_the_second_of_two_changes_at_once_is_refused_and_the_first_is_kept(
    pool, tenant, first, second, refusal, status, prompt, grants
):
    """Fails if two changes made from one page and waiting for one lock both land, or the
    later one overwrites or mixes with the earlier one."""
    plane, google = drive_plane(pool, tenant)
    await plane.connect_drive(tenant, ROOT)
    serve_sheet(google, ["name", "role"])
    created = sheet_definition() | {"system_prompt": "as created"}
    seen = await plane.add_agent(tenant, ROOT, "it-helper", created)
    target = (tenant, ROOT, "it-helper", 1)
    edited = seen.definition | {"system_prompt": "edited"}
    calls = {
        "submit": lambda: plane.submit_version(*target, base_sha256=seen.base_sha256),
        "edit": lambda: plane.edit_draft(*target, edited, base_sha256=seen.base_sha256),
        "add": lambda: plane.add_drive_grants(*target, [DriveItem(DRIVE_DOC, "Guide", "", "file")]),
    }
    async with PostgresUnitOfWork(pool).begin(tenant) as conn:
        tasks = []
        for name in (first, second):
            tasks.append(asyncio.create_task(calls[name]()))
            await queued(conn, len(tasks))
    kept, refused = await asyncio.gather(*tasks, return_exceptions=True)

    now = await plane.get_version(*target)
    assert kept == now
    assert type(refused) is refusal
    assert (now.status, now.definition["system_prompt"]) == (status, prompt)
    assert {g.id: g.columns for g in now.agent().grants.drive} == grants
    frozen = canonical_sha256(now.definition) if status == "pending" else None
    assert now.definition_sha256 == frozen


async def test_a_specialist_published_while_an_approval_waits_refuses_the_approval(pool, tenant):
    """Fails if what a version widens is compared before the publish holds the tenant's lock,
    so a specialist published in between answers in places the approver was not shown."""
    plane, _ = drive_plane(pool, tenant)
    await plane.add_agent(tenant, ROOT, "it-helper", helper_block() | {"specialists": ["hr"]})
    await plane.submit_version(tenant, ROOT, "it-helper", 1)
    await plane.add_agent(tenant, ROOT, "hr", helper_block() | {"description": "HR"})
    await plane.submit_version(tenant, ROOT, "hr", 1)
    shown = (await plane.version_review(tenant, ROOT, "it-helper", 1)).diff

    async with PostgresUnitOfWork(pool).begin(tenant) as conn:
        approval = asyncio.create_task(
            plane.publish_version(tenant, ROOT, "it-helper", 1, reviewed_access=shown.access_sha256)
        )
        await queued(conn, 1)
        await PostgresAgentStore(pool).publish(tenant, "hr", 1, ROOT, conn=conn)

    with pytest.raises(AccessChanged):
        await approval
    assert (await plane.get_version(tenant, ROOT, "it-helper", 1)).status == "pending"


@pytest.mark.parametrize(
    ("withdrawn", "refusal"),
    [("before the approval", "is draft"), ("while the approval waits", "changed since you opened")],
)
async def test_a_version_submitted_again_while_its_approval_runs_is_refused(
    pool, tenant, withdrawn, refusal
):
    """Fails if a version withdrawn and submitted again unchanged is published by an approval
    that checked it before, or that found it withdrawn and so checked nothing."""
    plane, _ = drive_plane(pool, tenant)
    store = PostgresAgentStore(pool)
    await plane.add_agent(tenant, ROOT, "it-helper", helper_block())
    seen = await plane.submit_version(tenant, ROOT, "it-helper", 1)
    if withdrawn == "before the approval":
        await store.withdraw(tenant, "it-helper", 1)

    async with PostgresUnitOfWork(pool).begin(tenant) as conn:
        approval = asyncio.create_task(
            plane.publish_version(
                tenant, ROOT, "it-helper", 1, reviewed_sha256=seen.definition_sha256
            )
        )
        # Refused before it asks for the lock, or waiting for it.
        await asyncio.wait(
            [approval, waiting := asyncio.create_task(queued(conn, 1))],
            return_when=asyncio.FIRST_COMPLETED,
        )
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
        if withdrawn != "before the approval":
            await store.withdraw(tenant, "it-helper", 1, conn=conn)
        again = await store.submit(tenant, "it-helper", 1, ROOT, conn=conn)

    assert again.definition_sha256 == seen.definition_sha256
    with pytest.raises(AgentStoreError, match=refusal):
        await approval
    assert await plane.get_version(tenant, ROOT, "it-helper", 1) == again


HANDBOOK = PickedObject("cccccccc000000000000000000000001", "page", "Handbook")
RULES = PickedObject("cccccccc000000000000000000000002", "page", "Rules")


@pytest.mark.parametrize(
    ("first", "granted", "picked"),
    [("choose", ["Rules", "Handbook"], {RULES.id, HANDBOOK.id}), ("submit", [], set())],
    ids=["another page chosen", "submitted"],
)
async def test_a_chosen_page_and_its_pick_land_together_after_what_came_first(
    pool, tenant, first, granted, picked
):
    """Fails if one of two people choosing pages at once loses theirs, or a choice the draft
    refuses still leaves its pick."""
    plane, _ = drive_plane(pool, tenant)
    await plane.invite_member(tenant, ROOT, "U_SECOND", "admin")
    block = helper_block()
    block["grants"]["notion"] = {"databases": [], "pages": []}
    await plane.add_agent(tenant, ROOT, "it-helper", block)
    calls = {
        "choose": lambda: plane.choose_notion(tenant, "U_SECOND", "it-helper", 1, [RULES]),
        "submit": lambda: plane.submit_version(tenant, ROOT, "it-helper", 1),
    }
    async with PostgresUnitOfWork(pool).begin(tenant) as conn:
        earlier = asyncio.create_task(calls[first]())
        await queued(conn, 1)
        later = asyncio.create_task(plane.choose_notion(tenant, ROOT, "it-helper", 1, [HANDBOOK]))
        await queued(conn, 2)
    _, outcome = await asyncio.gather(earlier, later, return_exceptions=True)

    assert isinstance(outcome, WaitingForApproval) == (first == "submit")
    now = await plane.get_version(tenant, ROOT, "it-helper", 1)
    assert [g.name for g in now.agent().grants.notion_pages] == granted
    assert set(await PostgresGrantPickStore(pool).for_agent(tenant, "it-helper")) == picked


async def test_opening_a_draft_needs_one_connection(db: TestDatabase, tenant):
    """Fails if a new draft asks the pool for a second connection while it holds one, which
    stops every request once enough people do it at once."""
    async with AsyncConnectionPool(
        db.app_url, min_size=1, max_size=1, timeout=2, open=False
    ) as pool:
        plane, _ = drive_plane(pool, tenant)
        await plane.add_agent(tenant, ROOT, "it-helper", helper_block())
        await plane.submit_version(tenant, ROOT, "it-helper", 1)
        await plane.publish_version(tenant, ROOT, "it-helper", 1)

        made, created = await plane.open_draft(tenant, ROOT, "it-helper")

    assert (made.version, created) == (2, True)
