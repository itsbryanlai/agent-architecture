"""A definition that names an action of a system the tenant connected itself: what may be saved,
and what happens once that action is gone."""

import copy
import html

import pytest

from agentos import ids
from agentos.access_diff import diff_access
from agentos.audience import EffectiveAudience
from agentos.config import ConfigError, parse_agents_config
from agentos.grant_picks import GrantNotPicked
from tests.conftest import TENANT, agents_dict
from tests.helpers.catalog import CLOSE, CUSTOM, LOOK_UP, TenantCatalog, ticket_tools
from tests.helpers.console_harness import (
    OWNER,
    ROOT,
    ConsoleHarness,
    using,
)
from tests.helpers.setup_chat import reader_block

AGENT = "it-helper"
PAGE = f"/ui/{TENANT}/agents/{AGENT}/versions/1"
MADE_UP = ids.custom_action_name(CUSTOM, "made up")


@pytest.fixture
async def h():
    harness = ConsoleHarness()
    await harness.seed_members()
    harness.plane.catalog = TenantCatalog(*ticket_tools())
    return harness


async def draft(h, actions, approvers=None):
    block = {**reader_block(), "actions": actions}
    if approvers:
        block["approval"] = {**block.get("approval", {}), "approvers": approvers}
    return await h.plane.add_agent(TENANT, ROOT if approvers else OWNER, AGENT, block)


async def tick(h, actions):
    base = (await h.agents.get_version(TENANT, AGENT, 1)).base_sha256
    return await h.plane.set_draft_actions(TENANT, OWNER, AGENT, 1, actions, base_sha256=base)


@pytest.mark.parametrize(
    ("actions", "approvers", "refused"),
    [
        ([LOOK_UP, CLOSE], None, None),
        ([MADE_UP], None, "There is no action x_"),
        (["x_not_a_name"], None, "x_not_a_name"),
        ([CLOSE], {CLOSE: "U_SECOND"}, None),
        ([LOOK_UP], {LOOK_UP: "U_SECOND"}, "changes nothing somebody can approve"),
        ([CLOSE], {MADE_UP: "U_SECOND"}, "There is no action x_"),
    ],
    ids=[
        "exist",
        "unknown",
        "no such shape",
        "approved write",
        "approved read",
        "approved unknown",
    ],
)
async def test_a_new_name_must_exist_when_it_is_saved(h, actions, approvers, refused):
    """Fails if a definition is saved with an action nobody has, or one that exists is refused."""
    if refused is None:
        record = await draft(h, actions, approvers)
        assert record.agent().actions == set(actions)
        assert record.agent().approval.approvers == (approvers or {})
        return
    with pytest.raises(ConfigError, match=refused):
        await draft(h, actions, approvers)
    assert await h.agents.get_version(TENANT, AGENT, 1) is None


async def test_a_draft_with_a_gone_action_still_loads_and_changes(h):
    """Fails if the page or an edit breaks on an action that is gone, or it cannot be unticked,
    or can be ticked again."""
    await draft(h, ["search_items", LOOK_UP])
    h.plane.catalog.gone(LOOK_UP)
    async with using(await h.signed_in(OWNER)) as client:
        shown = html.unescape((await client.get(PAGE)).text)
    assert "An action of a connected system that is no longer available" in shown

    kept = await tick(h, [LOOK_UP, "my_items"])
    assert kept.agent().actions == {"my_items", LOOK_UP}
    dropped = await tick(h, ["my_items"])
    assert dropped.agent().actions == {"my_items"}
    with pytest.raises(ConfigError, match="There is no action"):
        await tick(h, [LOOK_UP])


async def test_a_gone_action_stops_submit_and_publish(h):
    """Fails if a version goes to an admin, or live, naming an action that no longer exists."""
    await draft(h, ["search_items", CLOSE])
    catalog = h.plane.catalog
    h.plane.catalog = gone = TenantCatalog(*ticket_tools())
    gone.gone(CLOSE)
    with pytest.raises(ConfigError, match="no longer available"):
        await h.plane.submit_version(TENANT, OWNER, AGENT, 1)

    h.plane.catalog = catalog
    await h.plane.submit_version(TENANT, OWNER, AGENT, 1)
    h.plane.catalog = gone
    with pytest.raises(ConfigError, match="no longer available"):
        await h.plane.publish_version(TENANT, ROOT, AGENT, 1)

    assert await h.agents.published(TENANT, AGENT) is None


async def test_an_approver_of_a_gone_action_stops_no_submit(h):
    """Fails if a version can't be submitted because of a rule only an admin can remove."""
    await draft(h, ["search_items"], {CLOSE: "U_SECOND"})
    h.plane.catalog = TenantCatalog(*ticket_tools())
    h.plane.catalog.gone(CLOSE)

    submitted = await h.plane.submit_version(TENANT, ROOT, AGENT, 1)

    assert submitted.agent().approval.approvers == {CLOSE: "U_SECOND"}


async def test_a_creator_tries_no_custom_action_an_admin_has_not_published(h):
    """Fails if a creator reads a connected system from the console before an admin agreed."""
    await draft(h, ["search_items", LOOK_UP])

    with pytest.raises(GrantNotPicked) as err:
        await h.plane.version_to_try(TENANT, OWNER, AGENT, 1)

    assert "Look up tickets" in str(err.value)


BASE = EffectiveAudience(True, ("C111",), False, (), False)


@pytest.mark.parametrize(
    ("before", "after", "line", "widens"),
    [
        ([], [LOOK_UP], "Look up tickets", True),
        ([LOOK_UP], [], "Look up tickets", False),
        ([], [MADE_UP], "no longer available", True),
        ([MADE_UP], [], "no longer available", False),
    ],
    ids=["added", "removed", "added and gone", "removed and gone"],
)
async def test_an_action_of_any_source_is_in_the_comparison(before, after, line, widens):
    """Fails if an action the comparison cannot describe is left out, or does not count as wider
    access when it is new."""
    old = parse_agents_config(agents_dict()).agents[AGENT]
    new = copy.deepcopy(old)
    old.actions, new.actions = frozenset(before), frozenset(after)
    tools = await TenantCatalog(*ticket_tools()).tools(TENANT, new)

    diff = diff_access(old, new, BASE, BASE, tools)

    [change] = diff.changes
    assert line in f"{change.text()} {change.plain}"
    assert (change.widens, diff.widens) == (widens, widens)
