"""Who else must approve an agent's changes: who may set it, and what the pages say."""

import re

import pytest

from agentos.control import Forbidden
from agentos.slack_directory import DirectoryEntry
from tests.conftest import TENANT
from tests.helpers.agents import edit_now, helper_block, republish
from tests.helpers.console_harness import (
    OWNER,
    ROOT,
    ConsoleHarness,
    changes_in,
    csrf_token,
    part_in,
    post,
    using,
)

DANA = {"*": "U_DANA"}
AGENT = f"/ui/{TENANT}/agents/it-helper"


def block(approvers=None) -> dict:
    definition = {**helper_block(), "actions": ["create_item"]}
    definition["approval"] = {"approvers": approvers} if approvers else {}
    return definition


@pytest.fixture
async def h():
    harness = ConsoleHarness()
    await harness.seed_members()
    await harness.slack_directory.replace(
        TENANT, "person", [DirectoryEntry("U_DANA", "Dana")], harness.clock()
    )
    await harness.slack_directory.replace(
        TENANT, "group", [DirectoryEntry("S_LEADS", "Dana's leads")], harness.clock()
    )
    return harness


async def published(h, *approvers) -> None:
    """The creator's agent, published once for each map of approvers."""
    record = await h.agents.create_agent(TENANT, "it-helper", block(approvers[0]), OWNER)
    await h.agents.submit(TENANT, "it-helper", record.version, OWNER)
    await h.agents.publish(TENANT, "it-helper", record.version, ROOT)
    for named in approvers[1:]:
        await republish(h.agents, "it-helper", lambda d, to=named: d.update(block(to)))


async def by_import(h, actor) -> dict:
    record = await h.plane.add_agent(TENANT, actor, "new-one", block(DANA))
    return record.agent().approval.approvers


async def by_edit(h, actor) -> dict:
    await published(h, None)
    draft, _ = await h.plane.open_draft(TENANT, actor, "it-helper")
    return (await edit_now(h.plane, actor, draft.version, block(DANA))).agent().approval.approvers


async def by_removal(h, actor) -> dict:
    await published(h, DANA)
    draft, _ = await h.plane.open_draft(TENANT, actor, "it-helper")
    return (await edit_now(h.plane, actor, draft.version, block())).agent().approval.approvers


async def by_form(h, actor) -> dict:
    await published(h, None)
    draft, _ = await h.plane.open_draft(TENANT, actor, "it-helper")
    record = await h.plane.set_draft_approvers(
        TENANT, actor, "it-helper", draft.version, DANA, base_sha256=draft.base_sha256
    )
    return record.agent().approval.approvers


@pytest.mark.parametrize(
    ("route", "left"),
    [(by_import, DANA), (by_edit, DANA), (by_removal, {}), (by_form, DANA)],
    ids=lambda v: getattr(v, "__name__", None),
)
async def test_only_an_admin_changes_who_else_must_approve(h, route, left):
    """Fails if a creator names or removes an approver by any way to change an agent, or an
    admin cannot."""
    assert await route(h, ROOT) == left
    fresh = ConsoleHarness()
    await fresh.seed_members()
    with pytest.raises(Forbidden):
        await route(fresh, OWNER)


async def test_a_creators_copy_of_an_older_version_keeps_the_approver_that_is_on(h):
    """Fails if a creator gets rid of the approver by copying a version from before it was set,
    or cannot submit the copy."""
    await published(h, None, DANA)
    draft, _ = await h.plane.open_draft(TENANT, OWNER, "it-helper", from_version=1)
    assert draft.agent().approval.approvers == DANA
    sent = await h.plane.submit_version(TENANT, OWNER, "it-helper", draft.version)
    assert sent.status == "pending"


@pytest.mark.parametrize(
    ("before", "after", "shown"),
    [
        (None, DANA, ("added", "Dana must approve every change", False)),
        (DANA, None, ("removed", "Dana must approve every change", True)),
        (
            DANA,
            {"*": "S_LEADS"},
            (
                "changed",
                "Anyone in Dana's leads must approve every change, before it was Dana",
                True,
            ),
        ),
    ],
)
async def test_the_publish_page_says_in_names_who_must_approve(h, before, after, shown):
    """Fails if the admin is not told that an approver was named, or that losing or replacing
    one lets the agent do more."""
    await published(h, before)
    draft, _ = await h.plane.open_draft(TENANT, ROOT, "it-helper")
    draft = await edit_now(h.plane, ROOT, draft.version, block(after))
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"{AGENT}/versions/{draft.version}")).text
    assert shown in changes_in(page)


async def test_an_admin_finds_and_names_an_approver_and_a_creator_only_reads_it(h):
    """Fails if the form does not save who was found, the page keeps from the admin that the
    approver sees the request, or a creator is offered the form."""
    await published(h, None)
    draft, _ = await h.plane.open_draft(TENANT, ROOT, "it-helper")
    url = f"{AGENT}/versions/{draft.version}"
    c = await h.signed_in(ROOT)
    async with using(c):
        found = (await c.get(f"{url}?approver_name=dana")).text
        assert re.findall(r'name="approver" value="([^"]+)"', found) == ["S_LEADS", "U_DANA"]
        base = re.search(r'name="base_sha256" value="([^"]+)"', found)[1]
        form = {"base_sha256": base, "request_id": "a" * 32, "action": "*", "approver": "U_DANA"}
        saved = await post(c, f"{url}/approvers", await csrf_token(c), **form)
        page = part_in((await c.get(saved.headers["location"])).text, "approvers")
    c = await h.signed_in(OWNER)
    async with using(c):
        read = part_in((await c.get(url)).text, "approvers")
    assert "Every change: Dana" in page
    assert "They see the whole request, even if they can't use this agent." in page
    assert "Every change Dana" in read and "Only an admin can change this." in read
    assert "Find" not in read
    stored = await h.agents.get_version(TENANT, "it-helper", draft.version)
    assert stored.agent().approval.approvers == DANA


@pytest.mark.parametrize(
    ("sent", "status", "left"),
    [({}, 422, DANA), ({"remove": "yes"}, 303, {})],
    ids=["none", "remove"],
)
async def test_only_remove_takes_an_approver_away(h, sent, status, left):
    """Fails if a save with nobody chosen drops the approver, or Remove does not."""
    await published(h, DANA)
    draft, _ = await h.plane.open_draft(TENANT, ROOT, "it-helper")
    url = f"{AGENT}/versions/{draft.version}"
    form = {"base_sha256": draft.base_sha256, "request_id": "a" * 32, "action": "*", **sent}
    c = await h.signed_in(ROOT)
    async with using(c):
        answer = await post(c, f"{url}/approvers", await csrf_token(c), **form)
    stored = await h.agents.get_version(TENANT, "it-helper", draft.version)
    assert (answer.status_code, stored.agent().approval.approvers) == (status, left)


async def test_a_search_that_finds_only_a_guest_offers_nobody(h):
    """Fails if the page offers a guest, or a save button with nobody to choose."""
    await h.slack_directory.replace(
        TENANT, "person", [DirectoryEntry("U_GUEST", "Gus", is_guest=True)], h.clock()
    )
    await published(h, None)
    draft, _ = await h.plane.open_draft(TENANT, ROOT, "it-helper")
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"{AGENT}/versions/{draft.version}?approver_name=gus")).text
    assert "Gus is a guest, and a guest can't approve." in part_in(page, "approvers")
    assert "Save who must approve" not in page
