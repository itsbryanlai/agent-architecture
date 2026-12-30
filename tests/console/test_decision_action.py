"""Letting an agent list what a decision affects: on its page, at saving and at approval."""

import pytest

from tests.conftest import TENANT
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import (
    OWNER,
    ROOT,
    ConsoleHarness,
    changes_in,
    csrf_token,
    post,
    using,
)
from tests.helpers.partners import turned_on

AGENT = "it-helper"
TOOL = "find_affected_places"
LABEL = "List what a decision affects"
DRAFT = f"/ui/{TENANT}/agents/{AGENT}/versions/1"


@pytest.mark.parametrize("on", [True, False], ids=["on", "off"])
async def test_the_action_can_be_ticked_only_where_it_is_turned_on(on):
    """Fails if a creator is offered an action this deployment has turned off, a saved form can
    add it all the same or is refused without a reason, or it can't be ticked where it is on."""
    h = ConsoleHarness(decisions_on=on)
    await h.seed_members()
    await h.plane.add_agent(TENANT, OWNER, AGENT, helper_block())
    base = (await h.agents.get_version(TENANT, AGENT, 1)).base_sha256

    async with using(await h.signed_in(OWNER)) as c:
        assert (LABEL in (await c.get(DRAFT)).text) is on
        fields = {"action": ["search_items", TOOL], "request_id": "r1", "base_sha256": base}
        saved = await post(c, f"{DRAFT}/actions", await csrf_token(c), **fields)

    held = (await h.agents.get_version(TENANT, AGENT, 1)).agent().actions or ()
    assert (TOOL in held) is on
    assert saved.status_code == (303 if on else 422)
    if not on:
        assert (
            f"&#39;{LABEL}&#39; isn&#39;t turned on here, so it can&#39;t be added." in saved.text
        )


async def test_an_admin_sees_the_action_as_more_access_before_it_is_live():
    """Fails if a version that adds the action looks as if it changes nothing."""
    h = ConsoleHarness(decisions_on=True)
    await h.seed_members()
    await turned_on(h, AGENT, helper_block() | {"actions": ["search_items"]}, OWNER)
    draft = await h.agents.create_draft(TENANT, AGENT, OWNER)
    block = helper_block() | {"actions": ["search_items", TOOL]}
    await h.agents.replace_draft(TENANT, AGENT, draft.version, block)
    await h.agents.submit(TENANT, AGENT, draft.version, OWNER)

    async with using(await h.signed_in(ROOT)) as c:
        page = (await c.get(f"/ui/{TENANT}/agents/{AGENT}/versions/{draft.version}")).text

    assert [(kind, more) for kind, words, more in changes_in(page) if LABEL in words] == [
        ("added", True)
    ]
