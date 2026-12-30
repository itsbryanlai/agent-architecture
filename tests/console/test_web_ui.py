"""The web console pages: what each role sees, what a form may do, and what is escaped.

Everything is in memory: the stores, a fake Notion and a fake Slack sign-in.
"""

import asyncio
import html
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from agentos import ids
from agentos.agent_feedback import FEEDBACK_DAYS
from agentos.agent_health import AVAILABLE, UNAVAILABLE, AgentHealth
from agentos.audience_pauses import CHANNEL_SHARED
from agentos.audit import canonical_sha256
from agentos.config import ASSISTANT_ID, SETUP_ID, parse_agent
from agentos.control import Forbidden
from agentos.feedback import AnswerFeedback
from agentos.grant_picks import PickedObject
from agentos.knowledge.reads import CONTENT_FULL_TEXT, KnowledgeRead
from agentos.knowledge.search import NO_MATCH
from agentos.models import NO_ANSWER, AuditEvent
from agentos.notion_picker import HttpNotionOAuth, Picker, PickerConfig
from agentos.slack_client import FakeSlack, SlackLookupError, SlackUser
from agentos.slack_directory import DirectoryEntry
from agentos.trigger_store import TriggerRun
from agentos.usage import UsageEvent
from agentos.web_ui import SKELETON, definition_text, parse_definition
from tests.conftest import (
    DB_ID,
    GLOBEX,
    ROOT_A,
    TEAM,
    TENANT,
    default_schema,
    knowledge_agents_dict,
)
from tests.helpers.agents import edit_now, helper_block, make_published
from tests.helpers.budgets import D, usage_row
from tests.helpers.console_harness import (
    ADMIN2,
    CONSOLE_URL,
    OTHER,
    OWNER,
    ROOT,
    ConsoleHarness,
    access_shown,
    changes_in,
    csrf_in,
    csrf_token,
    fake_slack_for,
    post,
    using,
    without_folds,
)
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.setup_chat import talk_harness

UI = f"/ui/{TENANT}"
VERSION = f"{UI}/agents/it-helper/versions/1"
NO_PERMISSION = "You don't have permission to do this. Ask an admin."


@pytest.fixture
async def h():
    harness = ConsoleHarness()
    await harness.seed_members()
    return harness


async def base_now(h) -> str:
    """The base a page opened just now carries for version 1."""
    return (await h.agents.get_version(TENANT, "it-helper", 1)).base_sha256


def form_field(page: str, action: str, name: str) -> str:
    """The value a form of the page would post for a hidden field."""
    form = re.search(rf'<form[^>]*action="{re.escape(action)}".*?</form>', page, re.DOTALL)
    return re.search(rf'name="{name}" value="([^"]*)"', form[0])[1]


def kinds(h) -> list[str]:
    return [e.kind for e in h.audit.events if e.tenant_id == TENANT]


async def make_pending(h, user=OWNER):
    await h.plane.add_agent(TENANT, user, "it-helper", helper_block())
    await h.plane.submit_version(TENANT, user, "it-helper", 1)


async def shown(h, action: str) -> dict[str, str]:
    """The hidden field an admin's publish form carries: the hash of the version just shown."""
    if action != "publish":
        return {}
    record = await h.agents.get_version(TENANT, "it-helper", 1)
    now = await h.agents.published(TENANT, "it-helper")
    return {
        "definition_sha256": record.definition_sha256,
        "widening": "yes",
        "reviewed_published": "none" if now is None else str(now.version),
        "reviewed_access": await access_shown(h.plane),
    }


async def status_of_version(h, version=1) -> str:
    return (await h.agents.get_version(TENANT, "it-helper", version)).status


def strip(html: str) -> str:
    return re.sub(r"\s+", " ", html)


# --- every page renders for the roles that may see it -------------------------------


async def admin_page(h, path):
    await make_pending(h)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        return await c.get(path)


async def test_the_agents_page_links_the_admin_pages_and_offers_a_new_agent(h):
    """Fails if an admin's agent list leaves out the agent, a menu entry, or the way to the new-agent form, or that form carries no request token."""
    await make_pending(h)
    c = await h.signed_in(ROOT)
    async with using(c):
        page = await c.get(f"{UI}/agents")
        form = await c.get(f"{UI}/new-agent")
    assert page.status_code == 200 and "it-helper" in page.text
    for entry in ("agents", "people", "activity", "settings"):
        assert f'<a class="item" href="{UI}/{entry}"' in page.text, entry
    assert f'href="{UI}/new-agent"' in page.text
    assert 'name="request_id"' in form.text and 'name="definition"' in form.text


@pytest.mark.parametrize("status", [UNAVAILABLE, AVAILABLE], ids=["unavailable", "available"])
async def test_the_agents_list_badges_an_unavailable_agent(h, status):
    """Fails if the agents list does not say that an agent that is on cannot work, or says it
    of one that can."""
    await make_published(h.agents)
    await h.health.record(AgentHealth(TENANT, "it-helper", 1, status, None, h.clock()))
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"{UI}/agents")).text
    assert ("Not working" in page) is (status == UNAVAILABLE)


async def turn_it_off(h):
    await h.plane.turn_off(TENANT, ROOT, "agent", "it-helper")


async def break_it(h):
    await h.health.record(AgentHealth(TENANT, "it-helper", 1, UNAVAILABLE, None, h.clock()))


async def pause_it(h):
    await h.pauses.open_pause(TENANT, "it-helper", "C_OPS", CHANNEL_SHARED, h.clock())


def spend(cost, budget_of):
    async def happen(h):
        await h.plane.set_budget(TENANT, ROOT, budget_of, D("10"))
        await h.usage.record(usage_row("1", cost=cost))

    return happen


@pytest.mark.parametrize(
    ("happen", "state", "answering", "needs_someone"),
    [
        (None, "On", True, False),
        (turn_it_off, "Turned off", False, False),
        (break_it, "Not working", False, True),
        (pause_it, "Paused in one channel", True, True),
        (spend("9", "it-helper"), "On", True, False),
        (spend("10", "it-helper"), "Over budget", False, True),
        (spend(None, "it-helper"), "Cost not known", False, True),
        (spend("10", None), "Over budget", False, False),
    ],
    ids=[
        "on",
        "off",
        "not working",
        "paused",
        "within budget",
        "over budget",
        "unpriced",
        "organisation over budget",
    ],
)
async def test_the_state_of_an_agent_is_true_with_and_without_a_change_waiting(
    h, happen, state, answering, needs_someone
):
    """Fails if an agent that is stopped reads as on, on the list or on its page, if a change
    that waits for the admin hides that state, or if it says the version that is on stays
    when none is answering."""
    await make_published(h.agents)
    if happen is not None:
        await happen(h)
    c = await h.signed_in(ROOT)
    async with using(c):
        before = (await c.get(f"{UI}/agents")).text
        own_page = (await c.get(f"{UI}/agents/it-helper")).text
        await h.agents.create_draft(TENANT, "it-helper", OWNER)
        await h.agents.submit(TENANT, "it-helper", 2, OWNER)
        waiting = (await c.get(f"{UI}/agents")).text

    def states(page):
        return re.findall(r'<span class="state[^"]*">([^<]*)</span>', page)

    assert states(before) == [state] and states(own_page)[0] == state
    assert ("Needs you (1)" in before) is needs_someone
    assert states(waiting) == [state, "Waiting for approval"]
    assert f'href="{UI}/agents/it-helper/versions/2"' in waiting
    assert ("The version that is on stays until then." in waiting) is answering


async def test_a_change_that_waits_is_withdrawn_from_the_agents_page_not_changed(h):
    """Fails if the page of an agent offers to change it while a change waits for approval,
    which only opens a page to read, or gives its creator no way to take that change back."""
    await make_published(h.agents, definition=helper_block())
    await h.members.add_member(TENANT, "U_EDITOR", "creator", ROOT)
    await h.agents.create_draft(TENANT, "it-helper", "U_EDITOR")
    c = await h.signed_in("U_EDITOR")
    async with using(c):
        drafting = (await c.get(f"{UI}/agents/it-helper")).text
        await h.plane.submit_version(TENANT, "U_EDITOR", "it-helper", 2)
        waiting = (await c.get(f"{UI}/agents/it-helper")).text
        withdraw = f"{UI}/agents/it-helper/versions/2/withdraw"
        token = form_field(waiting, withdraw, "csrf")
        await post(c, withdraw, token)

    assert ">Change<" in drafting
    assert ">Change<" not in waiting and "Open the change" not in waiting
    assert "A change is waiting for approval" in waiting
    assert f'href="{UI}/agents/it-helper/versions/2"' in waiting
    assert await status_of_version(h, 2) == "draft"


async def test_the_agent_page_lists_its_pending_version_and_its_creator(h):
    """Fails if the agent page does not list version 1 as pending with its creator."""
    page = await admin_page(h, f"{UI}/agents/it-helper")
    assert page.status_code == 200 and ">Version 1</a>" in page.text
    assert "Waiting for approval" in page.text and OWNER in page.text


async def test_the_version_page_offers_an_admin_the_controls_of_a_pending_version(h):
    """Fails if a pending version's page lacks reject, publish, check-grants or withdraw, offers submit, hides the definition, or a mutating control carries no request token."""
    page = await admin_page(h, VERSION)
    assert page.status_code == 200
    for control in ("/reject", "/publish", "/check-grants", "/withdraw"):
        assert f'action="{VERSION}{control}"' in page.text, control
    for control in ("/reject", "/publish", "/withdraw"):
        form = re.search(rf'<form[^>]*action="{VERSION}{control}".*?</form>', page.text, re.DOTALL)
        assert form and 'name="request_id"' in form.group(0), control
    assert "/submit" not in page.text  # it is already pending
    assert "system_prompt" in page.text and "<pre>" in page.text


async def test_the_members_page_lists_members_and_their_source(h):
    """Fails if the members page does not show the tenant-file admin as such, the creator, or the add form, or a form carries no request token."""
    page = await admin_page(h, f"{UI}/members")
    assert page.status_code == 200
    assert ROOT in page.text and "Always an admin" in page.text
    assert OWNER in page.text and "Add people" in page.text
    assert 'name="request_id"' in page.text


async def test_the_audit_page_lists_events_with_their_hashes(h):
    """Fails if the audit page leaves out an event kind or an event's full hash."""
    page = await admin_page(h, f"{UI}/audit")
    assert page.status_code == 200
    assert "agent_create" in page.text and "agent_submit" in page.text
    assert all(f"<dd>{e.input_sha256}</dd>" in page.text for e in h.audit.events)


async def test_a_creator_sees_their_own_agent_with_editing_controls_only(h):
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OWNER)
    async with using(c):
        agents = await c.get(f"{UI}/agents")
        assert agents.status_code == 200 and "it-helper" in agents.text
        menu = re.findall(r'<a class="item" href="([^"]+)"', agents.text)
        assert menu == [f"{UI}/agents", f"{UI}/usage"]

        draft = await c.get(VERSION)
        assert f'action="{VERSION}/submit"' in draft.text
        assert f'action="{VERSION}/check-grants"' in draft.text
        assert "<textarea" in draft.text and f'action="{VERSION}/edit"' in draft.text
        for control in ("/submit", "/edit"):
            form = re.search(
                rf'<form[^>]*action="{VERSION}{control}".*?</form>', draft.text, re.DOTALL
            )
            assert form and 'name="request_id"' in form.group(0), control
        for admin_only in ("/publish", "/reject"):
            assert admin_only not in draft.text

        await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
        pending = await c.get(VERSION)
        assert f'action="{VERSION}/withdraw"' in pending.text
        for admin_only in ("/publish", "/reject", "/edit"):
            assert admin_only not in pending.text
        assert "<textarea" not in pending.text


async def test_a_creator_cannot_open_an_agent_another_creator_made_and_it_is_not_listed(h):
    """Fails if a creator sees another creator's agent in the list, or can open its pages
    or its definition, or if an admin cannot."""
    await make_pending(h, OWNER)
    c = await h.signed_in(OTHER)
    async with using(c):
        listing = await c.get(f"{UI}/agents")
        assert listing.status_code == 200 and "it-helper" not in listing.text
        for path in (
            VERSION,
            f"{UI}/agents/it-helper",
            f"{UI}/agents/it-helper/feedback",
            f"{VERSION}/pick",
            f"{VERSION}/drive/pick",
            f"{VERSION}/drive/pick/tabs",
            f"{VERSION}/drive/pick/template",
            f"{VERSION}/drive/pick/section",
            f"{UI}/agents/nobody",
        ):
            page = await c.get(path)
            assert page.status_code == 404, path
            assert "system_prompt" not in page.text
    admin = await h.signed_in(ROOT)
    async with using(admin):
        assert "system_prompt" in (await admin.get(VERSION)).text


async def test_before_sign_in_an_unknown_tenant_and_a_real_one_answer_alike(h):
    """Fails if the JSON API or a console page tells a caller with no session which tenant IDs
    exist, by status or by body."""
    async with h.client() as c:
        for path in ("/tenants/{}/agents", "/tenants/{}/me", "/ui/{}/agents"):
            real = await c.get(path.format(TENANT), follow_redirects=False)
            unknown = await c.get(path.format("no-such-tenant"), follow_redirects=False)
            assert real.status_code == unknown.status_code, path
            assert real.status_code in (303, 401)
            assert real.text == unknown.text, path
            assert real.headers.get("location") == unknown.headers.get("location")
        signed = await h.signed_in(ROOT)
    async with using(signed):
        other = await signed.get(f"/tenants/{GLOBEX}/agents")
        unknown = await signed.get("/tenants/no-such-tenant/agents")
        assert (other.status_code, other.text) == (unknown.status_code, unknown.text)


async def test_the_admin_pages_are_refused_to_a_creator_by_the_control_plane(h):
    """Fails if a role refusal on a page shows raw IDs, or the JSON API's text changes."""
    c = await h.signed_in(OWNER)
    async with using(c):
        for path in ("/members", "/people", "/audit", "/activity", "/settings", "/switches"):
            response = await c.get(UI + path)
            assert response.status_code == 403
            assert NO_PERMISSION in html.unescape(response.text)
            assert f"'{OWNER}'" not in response.text
            assert OTHER not in response.text  # no member data in the refusal
        api = await c.get(f"/tenants/{TENANT}/members")
        assert api.json()["error"] == f"'{OWNER}' may not do this in tenant '{TENANT}'"


async def test_pages_need_a_session(h):
    await make_pending(h)
    async with h.client() as c:
        for path in (
            f"{UI}/agents",
            f"{UI}/agents/it-helper",
            f"{UI}/agents/it-helper/feedback",
            VERSION,
            f"{UI}/members",
            f"{UI}/audit",
            f"{UI}/settings",
        ):
            response = await c.get(path)
            assert response.status_code == 303 and response.headers["location"] == "/login", path
        for path in (
            f"{VERSION}/publish",
            f"{UI}/agents/it-helper/findings/close",
            f"{UI}/settings/routing",
            f"{UI}/settings/approvals",
            f"{UI}/settings/findings",
        ):
            posted = await post(c, path, "anything")
            assert posted.status_code == 303 and posted.headers["location"] == "/login", path
    assert await status_of_version(h) == "pending"


async def test_a_user_who_lost_their_role_sees_no_access_with_no_data(h):
    await make_pending(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        await h.members.remove_member(TENANT, OWNER)
        for path in (f"{UI}/agents", f"{UI}/agents/it-helper/feedback"):
            response = await c.get(path)
            assert response.status_code == 403, path
            assert "no role" in response.text and "it-helper" not in response.text


async def test_an_unknown_agent_or_version_is_a_404_page(h):
    await make_pending(h)
    c = await h.signed_in(ROOT)
    async with using(c):
        assert (await c.get(f"{UI}/agents/ghost")).status_code == 404
        missing = await c.get(f"{UI}/agents/it-helper/versions/9")
        assert missing.status_code == 404 and "has no version 9" in missing.text
        assert (await c.get(f"{UI}/agents/it-helper/versions/abc")).status_code == 404


async def test_an_unexpected_failure_is_a_plain_page_without_details(h):
    async def broken(*args, **kwargs):
        raise RuntimeError("secret-detail-from-the-database")

    h.plane.agent_summaries = broken
    c = await h.signed_in(ROOT)
    async with using(c):
        response = await c.get(f"{UI}/agents")
    assert response.status_code == 500
    assert "secret-detail" not in response.text and "Traceback" not in response.text


# --- the lifecycle through the forms ------------------------------------------------


async def test_creating_an_agent_through_the_form_makes_a_draft_and_says_so(h):
    """Fails if the create form redirects elsewhere, shows no notice, or audits another identity."""
    owner = await h.signed_in(OWNER)
    async with using(owner):
        created = await post(
            owner,
            f"{UI}/agents",
            await csrf_token(owner),
            agent_id="it-helper",
            definition=definition_text(helper_block()),
        )
        assert created.status_code == 303
        assert created.headers["location"] == f"{VERSION}?done=created"
        page = await owner.get(created.headers["location"])
    assert "Agent created as a draft." in page.text
    assert await status_of_version(h) == "draft"
    assert [(e.kind, e.identity) for e in h.audit.events] == [("agent_create", f"user:{OWNER}")]


async def test_saving_the_edit_form_replaces_the_draft_definition(h):
    """Fails if the edit form does not store the posted definition, or audits another identity."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    owner = await h.signed_in(OWNER)
    edited = helper_block() | {"actions": []}
    edited["max_steps"] = 4
    async with using(owner):
        saved = await post(
            owner,
            f"{VERSION}/edit",
            await csrf_token(owner),
            definition=definition_text(edited),
            base_sha256=await base_now(h),
        )
    assert saved.status_code == 303
    assert (await h.agents.get_version(TENANT, "it-helper", 1)).definition["max_steps"] == 4
    assert [(e.kind, e.identity) for e in h.audit.events][-1] == ("agent_edit", f"user:{OWNER}")


async def test_submitting_the_form_makes_the_version_pending(h):
    """Fails if the submit form leaves the version a draft, or audits another identity."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    owner = await h.signed_in(OWNER)
    async with using(owner):
        submitted = await post(
            owner, f"{VERSION}/submit", await csrf_token(owner), base_sha256=await base_now(h)
        )
    assert submitted.status_code == 303
    assert await status_of_version(h) == "pending"
    assert [(e.kind, e.identity) for e in h.audit.events][-1] == ("agent_submit", f"user:{OWNER}")


async def test_an_admin_publishing_through_the_form_records_the_admin_and_says_so(h):
    """Fails if the publish form does not publish as the admin, shows no notice, or skips the audit events."""
    await make_pending(h)
    admin = await h.signed_in(ADMIN2)
    async with using(admin):
        published = await post(
            admin, f"{VERSION}/publish", await csrf_token(admin), **await shown(h, "publish")
        )
        assert published.status_code == 303
        page = await admin.get(published.headers["location"])
    assert "Published." in page.text
    record = await h.agents.get_version(TENANT, "it-helper", 1)
    assert record.status == "published" and record.approved_by == ADMIN2
    assert [(e.kind, e.identity) for e in h.audit.events][-2:] == [
        ("agent_publish", f"user:{ADMIN2}"),
        ("widening_confirm", f"user:{ADMIN2}"),
    ]


async def test_withdraw_and_reject_send_a_pending_version_back_to_draft(h):
    await make_pending(h)
    owner, admin = await h.signed_in(OWNER), await h.signed_in(ADMIN2)
    async with using(owner), using(admin):
        assert (
            await post(owner, f"{VERSION}/withdraw", await csrf_token(owner))
        ).status_code == 303
        assert await status_of_version(h) == "draft"
        await post(
            owner, f"{VERSION}/submit", await csrf_token(owner), base_sha256=await base_now(h)
        )
        assert (await post(admin, f"{VERSION}/reject", await csrf_token(admin))).status_code == 303
        assert await status_of_version(h) == "draft"
    assert kinds(h) == [
        "agent_create",
        "agent_submit",
        "agent_withdraw",
        "agent_submit",
        "agent_reject",
    ]


async def test_a_new_draft_can_be_copied_from_a_version_and_a_second_goes_to_it(h):
    """Fails if a version cannot be copied into a new draft, or a second request makes
    another instead of opening the first and naming who started it."""
    slack = FakeSlack(users={OWNER: SlackUser(OWNER, TEAM, display_name="Sam")})
    h = ConsoleHarness(slack_for=fake_slack_for(slack))
    await h.seed_members()
    await make_pending(h)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    owner, admin = await h.signed_in(OWNER), await h.signed_in(ADMIN2)
    async with using(owner), using(admin):
        assert 'name="from_version" value="1"' in (await owner.get(VERSION)).text
        pages = []
        for c, fields in ((owner, {"from_version": "1"}), (admin, {})):
            made = await post(c, f"{UI}/agents/it-helper/drafts", await csrf_token(c), **fields)
            assert made.status_code == 303
            pages.append((await c.get(made.headers["location"])).text)

    assert "New draft created." in pages[0]
    assert "There is already an open change, started by Sam." in pages[1]
    assert [v.version for v in await h.agents.versions(TENANT, "it-helper")] == [2, 1]


@pytest.mark.parametrize(
    "form, typed, kept",
    [
        (
            "edit",
            {
                "definition": definition_text(
                    helper_block() | {"actions": [], "system_prompt": "What I typed"}
                )
            },
            "system_prompt: What I typed\n",
        ),
        ("actions", {"action": ["add_comment"]}, 'value="add_comment" checked'),
    ],
    ids=["definition", "actions"],
)
async def test_a_save_over_someone_elses_change_is_refused_and_keeps_what_was_typed(
    form, typed, kept
):
    """Fails if a save made from an older page overwrites a newer change, now or when it is
    sent again, or the page does not say who changed it and when or loses what was typed."""
    slack = FakeSlack(users={ADMIN2: SlackUser(ADMIN2, TEAM, display_name="Sam")})
    h = ConsoleHarness(slack_for=fake_slack_for(slack))
    await h.seed_members()
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OWNER)
    async with using(c):
        seen = form_field((await c.get(VERSION)).text, f"{VERSION}/{form}", "base_sha256")
        theirs = await edit_now(h.plane, ADMIN2, 1, helper_block() | {"actions": ["my_items"]})
        h.clock.now = theirs.changed_at + timedelta(minutes=2, seconds=5)
        c = await h.signed_in(OWNER)
        events = len(h.audit.events)
        for _ in range(2):
            page = await post(
                c, f"{VERSION}/{form}", await csrf_token(c), **typed, base_sha256=seen
            )
            assert page.status_code == 409
            text = html.unescape(page.text)
            assert "Sam changed this agent 2 minutes ago. Your changes were not saved." in text
            assert f'<a href="{VERSION}">Show the latest</a>' in text
            assert kept in text
            assert f'action="{VERSION}/submit"' not in text  # it would submit Sam's version
            seen = form_field(page.text, f"{VERSION}/{form}", "base_sha256")

    assert await h.agents.get_version(TENANT, "it-helper", 1) == theirs
    assert len(h.audit.events) == events


async def test_an_invalid_definition_comes_back_inline_with_the_text_kept(h):
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        for text, message in [
            ("name: [unclosed", "not valid YAML"),
            ("- just\n- a list\n", "must be a YAML mapping"),
            ("name: No prompt\nmax_steps: 3\n", "system_prompt"),
        ]:
            response = await post(c, f"{UI}/agents", token, agent_id="bad", definition=text)
            assert response.status_code == 422, text
            assert message in response.text
            assert text.split("\n")[0] in response.text
            assert 'value="bad"' in response.text
        assert await h.agents.get_agent(TENANT, "bad") is None
    assert kinds(h) == []


@pytest.mark.parametrize(
    "state, reason, links",
    [
        ("no hash", "This page is out of date. Copy your text and open the latest.", True),
        ("pending", "This change is waiting for approval. Withdraw it to edit it.", False),
    ],
    ids=["no hash", "pending"],
)
@pytest.mark.parametrize(
    "form, typed, kept",
    [
        ("edit", {"definition": "system_prompt: What I typed\nactions: []\n"}, "What I typed"),
        ("actions", {"action": ["add_comment"]}, "What you ticked, not saved: "),
    ],
    ids=["definition", "actions"],
)
async def test_a_save_that_cannot_be_made_says_what_to_do_and_gives_back_the_work(
    h, form, typed, kept, state, reason, links
):
    """Fails if a save from a form without a hash, or of a version waiting for approval,
    blames a person, does not say what to do, or loses what was typed or ticked."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    fields = dict(typed)
    if state == "pending":
        fields["base_sha256"] = await base_now(h)
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    elif form == "actions":
        kept = 'value="add_comment" checked'  # still a draft: the ticks are in the form
    before = await h.agents.get_version(TENANT, "it-helper", 1)
    c = await h.signed_in(OWNER)
    async with using(c):
        page = await post(c, f"{VERSION}/{form}", await csrf_token(c), **fields)

    text = html.unescape(page.text)
    assert page.status_code == 409
    assert reason in text and kept in text
    assert "changed this agent" not in text
    assert ("Show the latest" in text) is links
    assert await h.agents.get_version(TENANT, "it-helper", 1) == before


async def test_a_save_sent_twice_records_one_event(h):
    """Fails if the repeat of a save that already landed writes another audit event."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    base = await base_now(h)
    typed = definition_text(helper_block() | {"actions": [], "name": "Second name"})
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        for form, fields in (
            ("edit", {"definition": typed}),
            ("actions", {"action": ["my_items"]}),
        ):
            for _ in range(2):
                sent = await post(c, f"{VERSION}/{form}", token, base_sha256=base, **fields)
                assert sent.status_code == 303
            base = await base_now(h)

    assert kinds(h) == ["agent_create", "agent_edit", "agent_edit"]


async def test_submitting_a_draft_someone_changed_since_is_refused(h):
    """Fails if a person submits a definition they never saw."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OWNER)
    async with using(c):
        seen = form_field((await c.get(VERSION)).text, f"{VERSION}/submit", "base_sha256")
        await edit_now(h.plane, ADMIN2, 1, helper_block() | {"actions": ["my_items"]})
        sent = await post(c, f"{VERSION}/submit", await csrf_token(c), base_sha256=seen)

    assert sent.status_code == 409
    assert "Nothing was submitted." in sent.text and "Show the latest" in sent.text
    assert await status_of_version(h) == "draft"


@pytest.mark.parametrize("moved", [False, True], ids=["as shown", "changed since"])
async def test_starting_again_from_an_old_version_replaces_the_open_change(moved):
    """Fails if copying a named version while a change is open does not ask first, touches
    the open change, does not record which it replaced, or replaces one that moved on."""
    slack = FakeSlack(users={ADMIN2: SlackUser(ADMIN2, TEAM, display_name="Sam")})
    h = ConsoleHarness(slack_for=fake_slack_for(slack))
    await h.seed_members()
    await make_pending(h)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    await h.plane.new_draft(TENANT, ADMIN2, "it-helper")
    drafts = f"{UI}/agents/it-helper/drafts"
    live = (await h.agents.get_version(TENANT, "it-helper", 1)).published_at
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        asked = await post(c, drafts, token, from_version="1")
        if moved:
            await edit_now(h.plane, ADMIN2, 2, helper_block() | {"actions": ["my_items"]})
        theirs = await h.agents.get_version(TENANT, "it-helper", 2)
        fields = {
            name: form_field(asked.text, drafts, name)
            for name in ("from_version", "replaces_version", "replaces_sha256", "request_id")
        }
        sent = await post(c, drafts, token, **fields)

    assert asked.status_code == 200
    assert (
        "Sam has a change that isn't on yet. Start again from the version of "
        f"{live.day} {live:%B %Y}? Their change stays readable, but this one replaces it as "
        "the open change."
    ) in html.unescape(asked.text)
    assert "Start again from this version" in asked.text
    assert await h.agents.get_version(TENANT, "it-helper", 2) == theirs
    versions = [v.version for v in await h.agents.versions(TENANT, "it-helper")]
    if moved:
        assert sent.status_code == 409 and "Nothing new was started." in sent.text
        assert versions == [2, 1]
        return
    assert sent.headers["location"] == f"{UI}/agents/it-helper/versions/3?done=draft"
    assert versions == [3, 2, 1]
    event = h.audit.events[-1]
    assert (event.kind, event.agent_version, event.target) == ("agent_draft", 3, "replaces=2")


@pytest.mark.parametrize(
    "newest_live, says, link, submit",
    [
        (
            False,
            "Sam started a newer change. This one can't go live once that one does.",
            "Open the newer change",
            True,
        ),
        (
            True,
            "A newer version is already live, so this one can't go live.",
            "Open the live version",
            False,
        ),
    ],
    ids=["newer change open", "newer version live"],
)
async def test_the_page_of_a_replaced_draft_says_so_and_offers_a_copy(
    newest_live, says, link, submit
):
    """Fails if the owner of a replaced draft is not told, cannot reach the current one or
    copy their work, or is offered Submit first, or at all when it can never go live."""
    slack = FakeSlack(users={ADMIN2: SlackUser(ADMIN2, TEAM, display_name="Sam")})
    h = ConsoleHarness(slack_for=fake_slack_for(slack))
    await h.seed_members()
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await h.agents.create_draft(TENANT, "it-helper", ADMIN2, from_version=1)
    if newest_live:
        await h.plane.submit_version(TENANT, ADMIN2, "it-helper", 2)
        await h.plane.publish_version(TENANT, ROOT, "it-helper", 2)
    c = await h.signed_in(OWNER)
    async with using(c):
        old = html.unescape((await c.get(VERSION)).text)
        current = html.unescape((await c.get(f"{UI}/agents/it-helper/versions/2")).text)

    assert says in old and says not in current
    assert f'<a href="{UI}/agents/it-helper/versions/2">{link}</a>' in old
    offered = re.findall(r'action="[^"]*/(drafts|submit)"', old)
    assert offered == (["drafts", "submit"] if submit else ["drafts"])


async def test_submitting_a_version_already_submitted_says_so_plainly(h):
    """Fails if a second submit answers with version numbers and status names."""
    await make_pending(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        again = await post(
            c, f"{VERSION}/submit", await csrf_token(c), base_sha256=await base_now(h)
        )

    assert again.status_code == 409
    assert "This change is already waiting for approval." in again.text


async def test_a_bad_edit_keeps_the_draft_and_shows_the_text(h):
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        response = await post(
            c,
            f"{VERSION}/edit",
            token,
            definition="name: only a name\nactions: []\n",
            base_sha256=await base_now(h),
        )
        assert response.status_code == 422
        assert "only a name" in response.text and "system_prompt" in response.text
    stored = await h.agents.get_version(TENANT, "it-helper", 1)
    assert stored.definition["name"] == helper_block()["name"]


async def test_a_wrong_state_and_a_duplicate_are_409_pages(h):
    await make_pending(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        edit = await post(
            c,
            f"{VERSION}/edit",
            token,
            definition=definition_text(helper_block() | {"actions": []}),
            base_sha256=await base_now(h),
        )
        assert edit.status_code == 409
        again = await post(c, f"{VERSION}/submit", token, base_sha256=await base_now(h))
        assert again.status_code == 409
        duplicate = await post(
            c,
            f"{UI}/agents",
            token,
            agent_id="it-helper",
            definition=definition_text(helper_block()),
        )
        assert duplicate.status_code == 409


async def test_html_in_a_definition_is_escaped_everywhere_it_is_shown(h):
    definition = helper_block()
    definition["system_prompt"] = '<script>alert("pwned")</script> & <img src=x onerror=1>'
    definition["name"] = "<b>bold</b>"
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        created = await post(
            c, f"{UI}/agents", token, agent_id="it-helper", definition=definition_text(definition)
        )
        draft = await c.get(created.headers["location"])
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
        pending = await c.get(VERSION)
        rejected = await post(  # an invalid re-render echoes the text too
            c, f"{UI}/agents", token, agent_id="x", definition="<script>alert(1)</script>"
        )
    for page in (draft, pending, rejected):
        assert "<script>" not in page.text
        assert "<img" not in page.text and "<b>bold" not in page.text
    assert "&lt;script&gt;alert(&#34;pwned&#34;)&lt;/script&gt;" in pending.text
    assert "&lt;b&gt;bold&lt;/b&gt;" in pending.text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in rejected.text


async def test_a_notice_comes_only_from_a_fixed_key_never_from_the_url(h):
    c = await h.signed_in(OWNER)
    async with using(c):
        page = await c.get(f"{UI}/agents", params={"done": "<script>alert(1)</script>"})
        known = await c.get(f"{UI}/agents", params={"done": "saved"})
    assert page.status_code == 200 and "alert" not in page.text
    assert "Draft saved." in known.text


async def test_pages_load_nothing_from_outside_and_run_no_inline_script(h):
    """Fails if a page loads anything but the console's own stylesheet and script file, or
    runs a script written into the page."""
    await talk_harness(RefreshableKeyStore({(TENANT, 1): b"k" * 32}), h)
    await make_pending(h)
    c = await h.signed_in(ROOT)
    async with using(c):
        paths = ["/agents", "/members", "/audit", "/agents/it-helper"]
        paths += ["/welcome", "/agents/new", "/agents/it-helper/talk"]
        pages = [await c.get(UI + p) for p in paths]
        pages.append(await c.get(VERSION))
    for page in pages:
        assert page.status_code == 200
        assert "<style" not in page.text
        [script] = re.findall(r"<script[^>]*>[^<]*</script>", page.text)
        assert re.fullmatch(r'<script src="/static/console.js[^"]*" defer></script>', script)
        [sheet] = re.findall(r"<link [^>]*>", page.text)
        assert 'href="/static/console.css?v=' in sheet
        assert not re.search(r'(src|href)="https?:', page.text)


def test_the_new_agent_skeleton_is_a_valid_definition():
    parse_agent("skeleton", parse_definition(SKELETON), 1)


def test_a_definition_round_trips_through_its_text():
    definition = helper_block()
    definition["system_prompt"] = "line one\nline two with: a colon\n\n  indented\n"
    assert parse_definition(definition_text(definition)) == definition


# --- the grant check ----------------------------------------------------------------


async def test_the_grant_check_button_shows_the_result(h):
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        clean = await post(c, f"{VERSION}/check-grants", token)
        assert clean.status_code == 200
        assert "no problems" in clean.text and "IT requests" in clean.text and DB_ID in clean.text

        schema = default_schema()
        schema["Agent request ID"] = {"id": "reqid1", "type": "people"}
        h.notion.set_schema(DB_ID, schema)
        broken = await post(c, f"{VERSION}/check-grants", token)
        assert broken.status_code == 200 and "problems found" in broken.text
        assert "request_id" in broken.text
    assert kinds(h) == ["agent_create"]  # the check only reads


async def test_the_grant_check_is_refused_to_a_stranger(h):
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OTHER)
    async with using(c):
        response = await post(c, f"{VERSION}/check-grants", await csrf_token(c))
    assert response.status_code == 404


async def test_a_refused_publish_shows_the_grant_problems_and_changes_nothing(h):
    await make_pending(h)
    schema = default_schema()
    schema["Agent request ID"] = {"id": "reqid1", "type": "people"}
    h.notion.set_schema(DB_ID, schema)
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        refused = await post(c, f"{VERSION}/publish", token, **await shown(h, "publish"))
        assert refused.status_code == 409
        assert "grant problem" in refused.text and "request_id" in refused.text
        assert "problems found" in refused.text
        assert await status_of_version(h) == "pending"
        h.notion.set_schema(DB_ID, default_schema())
        assert (
            await post(c, f"{VERSION}/publish", token, **await shown(h, "publish"))
        ).status_code == 303
    assert await status_of_version(h) == "published"


async def test_a_stale_hash_publish_redirects_to_the_version_page_with_the_error(h):
    """Fails if a stale-hash publish renders a page at the POST URL instead of redirecting to the version page."""
    await make_pending(h)
    admin = await h.signed_in(ADMIN2)
    fields = await shown(h, "publish")
    fields["definition_sha256"] = "0" * 64
    async with using(admin):
        refused = await post(admin, f"{VERSION}/publish", await csrf_token(admin), **fields)
        assert refused.status_code == 303
        location = refused.headers["location"]
        assert location == f"{VERSION}?refused=version-changed"
        page = await admin.get(location)
    assert page.status_code == 200
    assert "changed since you opened it" in page.text
    assert await status_of_version(h) == "pending"


NOTION_DOWN = "Couldn't reach Notion just now; nothing was changed. Try again."


class Down:
    """A Notion that cannot be reached; the message must never reach the page."""

    async def retrieve_schema(self, database_id):
        raise TimeoutError("boom with a token inside")


@pytest.mark.parametrize("path", ["publish", "check-grants"])
async def test_notion_being_unreachable_is_a_503_page_with_a_message(h, path):
    await make_pending(h)
    h.notion = Down()
    c = await h.signed_in(ROOT)
    async with using(c):
        response = await post(c, f"{VERSION}/{path}", await csrf_token(c), **await shown(h, path))
    assert response.status_code == 503
    assert NOTION_DOWN in html.unescape(response.text)
    assert "token" not in response.text and "boom" not in response.text
    assert 'id="publish"' in response.text  # the version page, not a bare message
    assert await status_of_version(h) == "pending"
    assert "agent_publish" not in kinds(h)


async def test_the_grant_check_button_changes_nothing_when_notion_is_down(h):
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    before = await h.agents.get_version(TENANT, "it-helper", 1)
    h.notion = Down()
    c = await h.signed_in(OWNER)
    async with using(c):
        response = await post(c, f"{VERSION}/check-grants", await csrf_token(c))
    assert response.status_code == 503 and NOTION_DOWN in html.unescape(response.text)
    assert await h.agents.get_version(TENANT, "it-helper", 1) == before
    assert kinds(h) == ["agent_create"]


async def test_a_console_page_is_never_a_502_or_a_504():
    from agentos.control_errors import STATUS_BY_ERROR, page_status

    for status in STATUS_BY_ERROR.values():
        assert page_status(status) not in (502, 504)
    assert page_status(502) == 503 and page_status(504) == 503
    assert page_status(409) == 409 and page_status(404) == 404


@pytest.mark.parametrize("path", ["publish", "check-grants"])
async def test_an_unexpected_error_is_a_plain_500_page(h, path):
    await make_pending(h)
    fields = await shown(h, path)

    class Buggy:
        async def retrieve_schema(self, database_id):
            raise RuntimeError("secret detail inside")

    h.notion = Buggy()
    c = await h.signed_in(ROOT)
    async with using(c):
        response = await post(c, f"{VERSION}/{path}", await csrf_token(c), **fields)
    assert response.status_code == 500
    assert "Internal error." in response.text
    assert "secret" not in response.text and "RuntimeError" not in response.text
    assert await status_of_version(h) == "pending"


# --- members and the audit view -----------------------------------------------------


async def test_members_are_added_changed_and_removed_through_the_forms(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        added = await post(c, f"{UI}/members", token, user_id="U_NEW", role="creator")
        assert added.status_code == 303 and added.headers["location"].endswith("member-added")
        assert (await h.members.get_member(TENANT, "U_NEW")).role == "creator"
        assert (await post(c, f"{UI}/members/U_NEW/role", token, role="admin")).status_code == 303
        assert (await h.members.get_member(TENANT, "U_NEW")).role == "admin"
        assert (await post(c, f"{UI}/members/U_NEW/remove", token)).status_code == 303
        assert await h.members.get_member(TENANT, "U_NEW") is None
    assert kinds(h) == ["member_add", "member_role", "member_remove"]


async def test_member_refusals_are_pages_with_the_api_messages(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        duplicate = await post(c, f"{UI}/members", token, user_id=OWNER, role="creator")
        assert duplicate.status_code == 409 and "already has access" in duplicate.text
        bad_role = await post(c, f"{UI}/members", token, user_id="U_NEW", role="owner")
        assert bad_role.status_code == 422
        config_admin = await post(c, f"{UI}/members/{ROOT}/remove", token)
        assert config_admin.status_code == 403
        assert "set outside the console" in config_admin.text
        ghost = await post(c, f"{UI}/members/U_GHOST/remove", token)
        assert ghost.status_code == 404 and "have access" in ghost.text


async def test_a_creator_cannot_drive_the_admin_forms(h):
    await make_pending(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        for path, fields in [
            (f"{VERSION}/publish", {}),
            (f"{VERSION}/reject", {}),
            (f"{UI}/members", {"user_id": "U_NEW", "role": "admin"}),
            (f"{UI}/members/{OTHER}/role", {"role": "admin"}),
            (f"{UI}/members/{OTHER}/remove", {}),
            (f"{UI}/settings/routing", {"default_agent": "it-helper"}),
            (f"{UI}/settings/channels", {"channel": "C0REQUESTS", "agent_id": "it-helper"}),
            (f"{UI}/settings/approvals", {"action": "add_comment", "policy": "none"}),
            (f"{UI}/settings/notion/disconnect", {}),
            (f"{UI}/settings/webhook/reveal", {}),
            (f"{UI}/settings/webhook/confirm", {}),
            (f"{UI}/settings/webhook/clear", {}),
        ]:
            response = await post(c, path, token, **fields)
            assert response.status_code == 403, path
            assert NO_PERMISSION in html.unescape(response.text)
    assert await status_of_version(h) == "pending"
    assert await h.members.get_member(TENANT, "U_NEW") is None
    assert (await h.members.get_member(TENANT, OTHER)).role == "creator"
    assert kinds(h) == ["agent_create", "agent_submit"]


async def test_another_creator_cannot_submit_or_edit_an_agent_they_do_not_own(h):
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OTHER)
    async with using(c):
        token = await csrf_token(c)
        edit = await post(c, f"{VERSION}/edit", token, definition=definition_text(helper_block()))
        submit = await post(c, f"{VERSION}/submit", token, base_sha256=await base_now(h))
        case = await post(c, f"{VERSION}/test-cases", token, question="q", expect="refuse")
        run = await post(c, f"{VERSION}/test-run", token)
        results = await c.get(f"{VERSION}/test-run", headers={"X-Fragment": "yes"})
        listed_answer = await post(c, f"{VERSION}/pick/list", token, database=DB_ID)
        from_feedback = await post(
            c, f"{UI}/agents/it-helper/test-cases", token, conversation_id="c1", question_seq="1"
        )
    for refused in (edit, submit, case, run, results, listed_answer, from_feedback):
        assert refused.status_code == 404
        assert "agent &#39;it-helper&#39; does not exist" in refused.text
    assert await status_of_version(h) == "draft"


def listed(page) -> list[int]:
    """The numbers of the events an activity page lists, in its order."""
    return [int(n) for n in re.findall(r'data-event="(\d+)"', page.text)]


async def test_activity_is_newest_first_and_paged_within_the_chosen_agent_and_day(h):
    """Fails if a page of activity skips, repeats or misorders events, or shows events of
    another agent or day than the one chosen."""
    day = datetime(2026, 11, 14, tzinfo=UTC)
    for i in range(60):
        seed_event(h, "answer", at=day + timedelta(minutes=i))
    seed_event(h, "answer", at=day - timedelta(seconds=1))
    seed_event(h, "answer", at=day + timedelta(days=1))
    seed_event(h, "answer", at=day)
    h.audit.events[-1] = replace(h.audit.events[-1], agent_id="other")
    c = await h.signed_in(ROOT)
    async with using(c):
        everything = listed(await c.get(f"{UI}/activity"))
        first = await c.get(f"{UI}/activity?agent=it-helper&day=2026-11-14")
        link = re.search(r'href="([^"]*before=\d+)"', first.text)[1]
        second = await c.get(html.unescape(link))
        junk = await c.get(f"{UI}/activity?before=x&day=x&agent=X!")
    assert len(everything) == 50 and listed(junk) == everything
    wanted = [e.seq for e in h.audit.events[:60]]
    assert listed(first) == wanted[:9:-1]
    assert listed(second) == wanted[9::-1]
    assert "before=" not in second.text


async def test_an_agent_never_turned_on_is_named_only_to_who_may_see_it(h):
    """Fails if a page shows an agent that was never turned on by its ID, two agents of one
    name alike, or the name of an agent to a creator who may not see it."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await h.plane.add_agent(TENANT, OWNER, "it-second", helper_block())
    theirs = {**helper_block(), "name": "Release check"}
    await h.plane.add_agent(TENANT, OTHER, "release-test", theirs)
    admin, creator = await h.signed_in(ROOT), await h.signed_in(OWNER)
    async with using(admin), using(creator):
        everything = (await admin.get(f"{UI}/activity")).text
        budgets = (await admin.get(f"{UI}/usage")).text
        own = (await creator.get(f"{UI}/usage")).text
    options = dict(re.findall(r'<option value="([^"]+)"[^>]*>(.*?)</option>', everything))
    assert options["release-test"] == "Release check"
    assert options["it-helper"] == "IT helper (it-helper)"
    assert options["it-second"] == "IT helper (it-second)"
    assert '<span class="grow">Release check</span>' in budgets
    assert "IT helper (it-helper)" in own and "Release check" not in own


async def test_a_channel_cannot_be_fixed_to_an_agent_never_turned_on_and_says_why(h):
    """Fails if fixing a channel to an agent that is not published blames who may use it
    instead of saying it is not published."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(ROOT)
    async with using(c):
        refused = await post(
            c,
            f"{UI}/settings/channels",
            await csrf_token(c),
            channel="C0OTHER",
            agent_id="it-helper",
            request_id="a" * 32,
        )
    assert "it-helper isn't published" in html.unescape(refused.text)


@pytest.mark.parametrize("old, new", [("members", "people"), ("audit", "activity")])
async def test_an_old_address_still_leads_to_the_same_page(h, old, new):
    """Fails if a bookmark from before the new menu no longer opens the page it named."""
    await make_pending(h)
    c = await h.signed_in(ROOT)
    async with using(c):
        was, now = await c.get(f"{UI}/{old}"), await c.get(f"{UI}/{new}")
    assert was.status_code == now.status_code == 200
    heading = re.compile("<h1>.*?</h1>")
    assert heading.findall(was.text) == heading.findall(now.text) != []


async def test_the_stylesheet_is_kept_only_under_the_address_of_its_version(h):
    """Fails if the stylesheet needs a session or has the wrong type, is fetched anew for
    every page, or an address of another version is remembered with this one's styles."""
    signed_in = await h.signed_in(ROOT)
    async with using(signed_in):
        page = (await signed_in.get(f"{UI}/agents")).text
    async with h.client() as c:
        current = await c.get(re.search(r'href="(/static/console.css[^"]*)"', page)[1])
        other = await c.get("/static/console.css?v=another")
    assert current.status_code == 200
    assert current.headers["content-type"].startswith("text/css")
    assert "immutable" in current.headers["cache-control"]
    assert other.headers["cache-control"] == "no-store"


async def test_people_found_in_slack_are_added_together_and_a_refusal_names_who_was_added(h):
    """Fails if someone ticked is left out or recorded twice by a form sent twice, or a
    refusal part way hides who already has access."""
    people = [DirectoryEntry("U_NEW", "Nora New"), DirectoryEntry("U_NEXT", "Ned Next")]
    await h.slack_directory.replace(TENANT, "person", people, h.clock())
    c = await h.signed_in(ROOT)
    async with using(c):
        found = await c.get(f"{UI}/people?find=n")
        ticks = re.findall(r'name="user_id" value="([^"]+)"', found.text)
        form = {"user_id": ticks, "role": "creator", "request_id": "a" * 32}
        added = await post(c, f"{UI}/members", await csrf_token(c), **form)
        again = await post(c, f"{UI}/members", await csrf_token(c), **form)
        form = {"user_id": ["U_LAST", OWNER], "role": "creator", "request_id": "b" * 32}
        partly = await post(c, f"{UI}/members", await csrf_token(c), **form)
    assert (added.status_code, again.status_code, partly.status_code) == (303, 409, 409)
    assert "Added: U_LAST." in partly.text and f"{OWNER} already has access" in partly.text
    events = [e.target for e in h.audit.events if e.kind == "member_add"]
    assert sorted(events) == ["U_LAST", "U_NEW", "U_NEXT"]


async def test_activity_names_who_acted_and_one_publish_is_one_line():
    """Fails if an event is told as done by someone who only asked for it, publishing reads
    as several acts, or a tool reads as its function's name."""
    h = await named_harness(directory())
    await make_pending(h)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1, acknowledge_widening=True)
    seed_event(h, "tool_call", tool="search_items")
    seed_event(h, "approval", tool="create_item", approver=OWNER)
    seed_event(h, "write", tool="create_item", approver=OWNER)
    seed_event(h, "approval_closed", tool="declined", approver=OWNER)
    seed_event(h, "approval_closed", tool="expired")
    seed_event(h, "approval_closed", tool="declined_by_approver", approver=OWNER)
    seed_event(h, "approval_closed", tool="expired_at_approver")
    seed_event(h, "answer")
    seed_event(h, "tool_call", tool="read_doc")
    seed_event(h, "tool_call", tool="tool_since_removed")
    c = await h.signed_in(ADMIN2)
    async with using(c):
        page = html.unescape((await c.get(f"{UI}/activity")).text)
    told = re.findall(r'<span class="grow"><strong>(.*?)</strong> (.*?)</span>', page)
    assert told == [
        ("IT helper", f"looked something up for {ASKER}: Tool since removed"),
        ("IT helper", f"looked something up for {ASKER}: Read a Google Doc"),
        (ASKER, "asked IT helper"),
        ("IT helper", f"stopped waiting for the approver of a change {ASKER} asked for"),
        ("Olive Owner", "declined a change by IT helper"),
        ("IT helper", f"stopped waiting for {ASKER} to approve a change"),
        ("Olive Owner", "declined a change by IT helper"),
        ("IT helper", f"made a change for {ASKER}: Create Notion items"),
        ("Olive Owner", "approved a change by IT helper: Create Notion items"),
        ("IT helper", f"looked something up for {ASKER}: Search Notion items"),
        ("Robin Root", "published IT helper, which Olive Owner asked for"),
        ("Olive Owner", "asked for approval of IT helper"),
        ("Olive Owner", "created IT helper"),
    ]
    assert "Confirmed wider access" in page
    assert len(re.findall("data-event=", page)) == len(h.audit.events)


BY_ITSELF = "by itself, set up by Olive Owner"


async def test_activity_says_what_an_agent_did_by_itself_and_who_set_it_up():
    """Fails if work nobody asked for reads as somebody's request, or hides who set it up."""
    h = await named_harness(directory())
    await make_pending(h)
    run = TriggerRun(TENANT, "run-1", "it-helper", "tr-0000000a", "e", 1, OWNER, "run-1", h.clock())
    await h.triggers.skip(run, "late")
    seed_event(h, "tool_call", tool="search_items", conversation="run-1", requester="")
    for read in ("get_item", "read_form_responses", "read_file"):
        seed_event(h, "tool_call", tool=read, conversation="run-1", requester="")
    seed_event(h, "answer", conversation="run-1", requester="")
    decided = {"conversation": "run-1", "requester": "", "approver": OWNER}
    seed_event(h, "approval", tool="create_item", **decided)
    seed_event(h, "write", tool="create_item", **decided)
    seed_event(h, "approval_closed", tool="declined_by_approver", **decided)
    seed_event(h, "approval_closed", tool="expired_at_approver", **decided)
    seed_event(h, "answer", conversation="deleted since", requester="")
    seed_event(h, "work_pause", requester=OWNER)
    seed_event(h, "work_resume", requester=OWNER)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        page = html.unescape((await c.get(f"{UI}/activity")).text)
    told = re.findall(r'<span class="grow"><strong>(.*?)</strong> (.*?)</span>', page)
    looked = "looked something up by itself, set up by Olive Owner"
    assert told[:12] == [
        ("Olive Owner", "resumed work IT helper does by itself"),
        ("Olive Owner", "paused work IT helper does by itself"),
        ("IT helper", "posted by itself"),
        ("IT helper", f"stopped waiting for the approver of a change it proposed {BY_ITSELF}"),
        ("Olive Owner", f"declined a change IT helper proposed {BY_ITSELF}"),
        ("IT helper", f"made a change it proposed {BY_ITSELF}: Create Notion items"),
        ("Olive Owner", f"approved a change IT helper proposed {BY_ITSELF}: Create Notion items"),
        ("IT helper", "posted by itself, set up by Olive Owner"),
        ("IT helper", f"{looked}: Read a Drive file"),
        ("IT helper", f"{looked}: Read the answers of a Google Form"),
        ("IT helper", f"{looked}: Read a Notion item"),
        ("IT helper", f"{looked}: Search Notion items"),
    ]


async def test_activity_says_which_agent_asked_which():
    """Fails if an ask isn't told from both sides, what an asked agent did reads as its own idea or
    as a person's request, or what was asked can be seen."""
    h = await named_harness(directory(NAMES | {ASKER: "Alice Asker"}))
    await make_pending(h)
    await h.agents.create_agent(TENANT, "hr-helper", helper_block() | {"name": "HR helper"}, OWNER)
    run = TriggerRun(TENANT, "run-1", "it-helper", "tr-0000000a", "e", 1, OWNER, "run-1", h.clock())
    await h.triggers.skip(run, "late")
    for key in ("run-1", "talk"):
        asked = ids.partner_key(TENANT, key, "s0", 0)
        call = UsageEvent(TENANT, f"u-{key}", "llm", "hr-helper", 1, "m", conversation_id=asked)
        await h.usage.record(replace(call, root_conversation_id=key, at=h.clock()))
        requester = "" if key == "run-1" else ASKER
        read = {"tool": "search_items", "requester": "", "agent": "hr-helper"}
        seed_event(h, "tool_call", conversation=asked, target="it-helper", **read)
        ask = {"tool": "ask_agent", "conversation": key, "requester": requester}
        seed_event(h, "tool_call", target="hr-helper", **ask)
        seed_event(h, "tool_call", target="hr-helper", outcome="error", **ask)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        page = html.unescape((await c.get(f"{UI}/activity")).text)
    told = re.findall(r'<span class="grow"><strong>(.*?)</strong> (.*?)</span>', page)
    found = "Search Notion items"
    assert told[:6] == [
        ("IT helper", "asked HR helper while answering Alice Asker"),
        ("IT helper", "asked HR helper while answering Alice Asker"),
        ("HR helper", f"looked something up, asked by IT helper: {found}"),
        ("IT helper", "asked HR helper by itself, set up by Olive Owner"),
        ("IT helper", "asked HR helper by itself, set up by Olive Owner"),
        (
            "HR helper",
            f"looked something up, asked by IT helper, in work set up by Olive Owner: {found}",
        ),
    ]
    assert re.findall(r'<span class="small result">(.*?)</span>', page)[:2] == [
        "Could not finish",
        "",
    ]
    assert "Asked by IT helper, in work set up by Olive Owner" in page


@pytest.mark.parametrize(
    "path, fields, kept",
    [
        (
            "members",
            {"form": "found", "find": "n", "user_id": ["U_NEW", OWNER], "role": "admin"},
            [
                'name="find" value="n"',
                'value="U_NEXT"><span',
                'value="admin" checked',
            ],
        ),
        (
            "budgets",
            {"agent_id": "it-helper", "amount": "lots", "q": "helper", "page": "1"},
            ['value="lots"', 'name="q" value="helper"', "<details open>"],
        ),
        (
            "switches/off",
            {"scope": "writes", "target": "", "q": "helper", "page": "1"},
            ['name="q" value="helper"', '<details class="confirm" open>'],
        ),
        (
            "settings/channels",
            {"channel": "C0OTHER", "agent_id": "it-helper"},
            ['<option value="it-helper" selected>'],
        ),
    ],
    ids=["people", "budget", "switch", "channel"],
)
async def test_a_refused_form_keeps_what_was_typed_and_where_the_person_was(h, path, fields, kept):
    """Fails if a refused form comes back empty, or its page forgets the search it was on."""
    await make_pending(h)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1, acknowledge_widening=True)
    people = [DirectoryEntry("U_NEW", "Nora New"), DirectoryEntry("U_NEXT", "Ned Next")]
    await h.slack_directory.replace(TENANT, "person", people, h.clock())
    c = await h.signed_in(ROOT)
    async with using(c):
        refused = await post(c, f"{UI}/{path}", await csrf_token(c), **fields)
    assert refused.status_code in (409, 422)
    for part in kept:
        assert part in refused.text, part


async def test_an_admin_set_outside_the_console_can_lose_only_the_role_stored_here(h):
    """Fails if the page hides that such an admin also has a stored role, or removing it is
    refused or takes their access away."""
    await h.members.add_member(TENANT, ROOT, "creator", ADMIN2)
    c = await h.signed_in(ROOT)
    async with using(c):
        before = (await c.get(f"{UI}/people")).text
        removed = await post(c, f"{UI}/members/{ROOT}/remove", await csrf_token(c))
        after = await c.get(f"{UI}/people")
    assert f'action="{UI}/members/{ROOT}/remove"' in before
    assert removed.status_code == 303 and after.status_code == 200
    assert f'action="{UI}/members/{ROOT}/remove"' not in after.text
    assert await h.members.get_member(TENANT, ROOT) is None


async def test_the_audit_view_shows_actors_agents_approvers_and_hashes_only(h):
    await make_pending(h)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    c = await h.signed_in(ROOT)
    async with using(c):
        page = strip((await c.get(f"{UI}/audit")).text)
    assert "agent_publish" in page and "it-helper v1" in page
    assert f"<dd>{ROOT}</dd>" in page and f"<dd>{OWNER}</dd>" in page
    assert "user:" + ROOT in page
    assert helper_block()["system_prompt"] not in page


@pytest.mark.parametrize(
    ("built_in", "name", "page"),
    [
        (ASSISTANT_ID, "Assistant", "usage"),
        (ASSISTANT_ID, "Assistant", "audit"),
        (SETUP_ID, "Setup assistant", "usage"),
    ],
)
async def test_the_built_in_assistants_rows_are_shown_by_its_name(h, built_in, name, page):
    """Fails if the usage or audit page shows a built-in assistant's reserved ID."""
    await h.usage.record(usage_row("chose", agent=built_in, at=h.clock()))
    await h.audit.record(
        AuditEvent(
            tenant_id=TENANT,
            event_key="k1",
            kind="notice",
            agent_id=built_in,
            agent_version=1,
            requester_user_id=OWNER,
            identity=f"user:{OWNER}",
        )
    )
    c = await h.signed_in(ROOT)
    async with using(c):
        shown = strip((await c.get(f"{UI}/{page}")).text)
    assert re.search(f"<t?dd?>{name}", shown) and f">{built_in}" not in shown


async def test_ticking_actions_on_a_draft_saves_them_and_the_page_shows_them_checked(h):
    """Fails if the actions a creator ticks are not saved on the draft, the page does not show
    them checked after reload, or it does not flag a ticked Sheet action that has no Sheet."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        saved = await post(
            c,
            f"{VERSION}/actions",
            token,
            action=["create_item", "append_row"],
            request_id="r1",
            base_sha256=await base_now(h),
        )
        page = (await c.get(VERSION)).text

    assert saved.status_code == 303
    assert 'value="create_item" checked' in page and 'value="append_row" checked' in page
    assert 'value="search_items" checked' not in page
    assert 'data-hint="append_row"' in page


@pytest.mark.parametrize(
    "path, fields, status, message",
    [
        ("budgets", {"agent_id": "", "amount": "lots"}, 422, "Enter an amount"),
        ("budgets/remove", {"agent_id": ""}, 404, "no limit to remove"),
    ],
    ids=["set", "remove"],
)
async def test_a_refused_budget_stays_on_the_usage_page(h, path, fields, status, message):
    """Fails if a refused budget form leaves the Usage page or loses its status or message."""
    c = await h.signed_in(ROOT)
    async with using(c):
        refused = await post(c, f"{UI}/{path}", await csrf_token(c), **fields)
    assert refused.status_code == status
    assert "<h1>Usage and budgets</h1>" in refused.text
    assert message in re.search(r'<p class="error">(.*?)</p>', refused.text).group(1)


# --- forms: CSRF and origin ---------------------------------------------------------


FORM_ROUTES = [
    ("members", {"user_id": "U_NEW", "role": "creator"}),
    ("switches/off", {"scope": "writes", "target": ""}),
    ("budgets", {"agent_id": "mine", "amount": "5"}),
    ("settings/routing", {"default_agent": "it-helper"}),
    ("settings/channels", {"channel": "C0REQUESTS", "agent_id": "it-helper"}),
    ("settings/approvals", {"action": "add_comment", "policy": "none"}),
    ("settings/findings", {"weekly": "off"}),
    ("settings/notion/start", {}),
    ("settings/notion/disconnect", {}),
    ("settings/drive/connect", {}),
    ("settings/drive/disconnect", {}),
    ("settings/drive/google/start", {}),
    ("settings/calendar/connect", {}),
    ("settings/calendar/google/start", {}),
    ("settings/calendar/disconnect", {}),
    ("settings/webhook/reveal", {}),
    ("settings/webhook/confirm", {}),
    ("settings/webhook/clear", {}),
    ("agents/new", {"text": "hello"}),
    ("agents/it-helper/talk", {"text": "hello"}),
    ("agents/it-helper/findings/close", {"kind": "turn_failed", "why": "fixed"}),
    ("agents/it-helper/talk/try", {"text": "hello"}),
    ("agents/it-helper/talk/resend", {"thread": "talk"}),
    ("agents/it-helper/talk/again", {}),
    ("agents/it-helper/talk/card", {"card": "c1", "do": "declined"}),
    ("agents/it-helper/versions/1/test-cases", {"question": "q"}),
    ("agents/it-helper/versions/1/test-run", {}),
    ("agents/it-helper/versions/1/decisions", {"decision": "d", "links": "l"}),
    ("agents/it-helper/versions/1/decisions/dc1", {"decision": "d", "links": "l"}),
    ("agents/it-helper/versions/1/decisions/dc1/remove", {}),
    ("agents/it-helper/versions/1/decisions/dc1/belongs", {"key": "notion:p"}),
    ("agents/it-helper/versions/1/decision-check", {}),
    ("agents/it-helper/versions/1/decision-check/stop", {}),
    ("agents/it-helper/versions/1/actions", {"action": "create_item"}),
    ("agents/it-helper/versions/1/drive/pick/choose", {"pick_0": "yes"}),
    ("agents/it-helper/versions/1/drive/remove", {"grant_id": "drive-folder-0001"}),
    ("agents/it-helper/versions/1/calendar/add", {"calendar": "team@acme.test"}),
    ("agents/it-helper/versions/1/calendar/remove", {"grant_id": "team@acme.test"}),
    ("agents/it-helper/versions/1/may-ask", {"agent": "it-helper"}),
    ("agents/it-helper/versions/1/by-itself", {"ask": "hello"}),
    ("agents/it-helper/versions/1/by-itself/remove", {"trigger_id": "tr-0000000a"}),
    ("agents/it-helper/by-itself/tr-0000000a/pause", {}),
    ("agents/it-helper/by-itself/tr-0000000a/resume", {}),
    ("agents/it-helper/test-cases", {"conversation_id": "c1", "question_seq": "1"}),
]


async def test_a_form_without_the_right_token_or_origin_is_refused_and_changes_nothing(h):
    """Fails if a form post with a missing, wrong or cross-origin token or origin is accepted on any form route."""
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        for route, form in FORM_ROUTES:
            refused = [
                await post(c, f"{UI}/{route}", None, **form),
                await post(c, f"{UI}/{route}", "", **form),
                await post(c, f"{UI}/{route}", token + "x", **form),
                await post(c, f"{UI}/{route}", token[:-1], **form),
                await post(c, f"{UI}/{route}", "a" * len(token), **form),
            ]
            assert [r.status_code for r in refused] == [403] * 5, route
        content = "user_id=U_NEW&role=creator"
        urlencoded = {"Content-Type": "application/x-www-form-urlencoded"}
        wrong_origins = [
            {"Origin": "https://evil.example"},
            {"Origin": "null"},
            {"Origin": "http://console.example.com"},
            {"Origin": "https://other.example.org"},
            {"Origin": "https://console.example.com:444"},
            {},  # neither Origin nor Referer
            {"Referer": "https://evil.example/page"},
            {"Referer": "not a url"},
            {"Origin": CONSOLE_URL, "Sec-Fetch-Site": "cross-site"},
        ]
        for headers in wrong_origins:
            response = await c.post(
                f"{UI}/members",
                content=content + f"&csrf={token}",
                headers={**urlencoded, **headers},
            )
            assert response.status_code == 403, headers
        assert await h.members.get_member(TENANT, "U_NEW") is None
        assert await h.switches.list(TENANT) == []
        assert await h.budgets.list(TENANT) == []
        assert kinds(h) == []


async def test_the_referer_stands_in_when_the_browser_sends_no_origin(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        response = await c.post(
            f"{UI}/members",
            content=f"user_id=U_NEW&role=creator&csrf={token}",
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Referer": f"{CONSOLE_URL}/ui/{TENANT}/members",
            },
        )
    assert response.status_code == 303
    assert (await h.members.get_member(TENANT, "U_NEW")).role == "creator"


async def test_a_token_from_another_session_does_not_work(h):
    one, two = await h.signed_in(ROOT), await h.signed_in(ADMIN2)
    async with using(one), using(two):
        theirs = await csrf_token(two)
        response = await post(one, f"{UI}/members", theirs, user_id="U_NEW", role="creator")
    assert response.status_code == 403
    assert await h.members.get_member(TENANT, "U_NEW") is None


async def test_the_token_is_in_every_form_and_differs_per_session(h):
    await make_pending(h)
    one, two = await h.signed_in(ROOT), await h.signed_in(ADMIN2)
    async with using(one), using(two):
        page = await one.get(VERSION)
        forms = re.findall(r'<form[^>]*method="post"', page.text)
        assert len(forms) == len(re.findall(r'name="csrf"', page.text)) >= 5
        assert csrf_in(page.text) != csrf_in((await two.get(VERSION)).text)


async def test_the_form_body_has_a_size_limit(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        huge = await post(c, f"{UI}/agents", token, agent_id="x", definition="a" * 300_000)
    assert huge.status_code == 413


async def test_a_form_post_is_refused_on_the_json_routes(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        response = await post(c, f"/tenants/{TENANT}/members", token, user_id="U_X", role="admin")
    assert response.status_code == 415
    assert await h.members.get_member(TENANT, "U_X") is None


# --- headers, hosts and origins -----------------------------------------------------


async def test_security_headers_are_on_pages_redirects_json_and_refusals(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        responses = [
            await c.get(f"{UI}/agents"),
            await c.get("/login"),
            await c.get(f"/tenants/{TENANT}/me"),
            await c.get("/healthz"),
            await c.get(f"{UI}/agents", headers={"Host": "evil.example"}),
            await post(c, f"{UI}/members", None),
            await c.get(f"{UI}/agents/it-helper/talk/messages"),
        ]
    assert [r.status_code for r in responses] == [200, 303, 200, 200, 421, 403, 404]
    for response in responses:
        assert response.headers["content-security-policy"] == (
            "default-src 'self'; form-action 'self'; frame-ancestors 'none'"
        )
        assert response.headers["x-content-type-options"] == "nosniff"
        assert response.headers["x-frame-options"] == "DENY"
        assert response.headers["referrer-policy"] == "same-origin"
        assert response.headers["cache-control"] == "no-store"


async def test_the_host_allowlist_follows_the_console_url(h):
    async with h.client() as c:
        assert (await c.get("/login")).status_code == 303
        for host in ("evil.example", "console.example.com.evil.example", "other.example.org"):
            refused = await c.get("/login", headers={"Host": host})
            assert refused.status_code == 421, host
        for host in ("127.0.0.1:8100", "localhost:8100", "[::1]:8100"):
            assert (await c.get("/login", headers={"Host": host})).status_code == 303, host
    elsewhere = ConsoleHarness("https://other.example.org")
    async with elsewhere.client() as c:
        assert (await c.get("/login")).status_code == 303
        refused = await c.get("/login", headers={"Host": "console.example.com"})
        assert refused.status_code == 421
        assert (await c.get("/healthz", headers={"Host": "anything"})).status_code == 200


FROM_SLACK = {
    "Sec-Fetch-Site": "cross-site",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Dest": "document",
}


async def test_slack_may_send_the_browser_back_from_another_site_to_the_callback(h):
    async with h.client() as c:
        login = await c.get("/login")
        arriving = await c.get(
            "/auth/slack/callback",
            params={"code": "x", "state": "wrong"},
            headers={"Sec-Fetch-Site": "cross-site"},
        )
        assert login.status_code == 303
        assert arriving.status_code == 400  # reached the callback, which checked the state


async def test_the_redirect_after_sign_in_lands_on_the_console_although_the_browser_calls_it_cross_site(
    h,
):
    async with h.client() as c:
        login = await c.get("/login")
        query = parse_qs(urlsplit(login.headers["location"]).query)
        h.slack.nonce = query["nonce"][0]
        callback = await c.get(
            "/auth/slack/callback",
            params={"code": "made-up-code", "state": query["state"][0]},
            headers=FROM_SLACK,
        )
        assert callback.status_code == 303
        landing = await c.get(callback.headers["location"], headers=FROM_SLACK)
        assert landing.status_code == 200 and "New agent" in landing.text


async def test_a_link_from_another_site_opens_the_console_pages(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        for site in ("cross-site", "same-site"):
            headers = {**FROM_SLACK, "Sec-Fetch-Site": site}
            agents = await c.get(f"{UI}/agents", headers=headers)
            assert agents.status_code == 200 and "New agent" in agents.text, site
            assert (await c.head(f"{UI}/agents", headers=headers)).status_code == 200, site
            assert (await c.get("/", headers=headers)).status_code == 303, site
            assert (await c.get("/login", headers=headers)).status_code == 303, site


async def test_a_cross_site_page_get_that_is_not_a_top_level_navigation_is_refused(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        refused = [
            {**FROM_SLACK, "Sec-Fetch-Dest": "iframe"},
            {**FROM_SLACK, "Sec-Fetch-Dest": "frame"},
            {**FROM_SLACK, "Sec-Fetch-Dest": "object"},
            {**FROM_SLACK, "Sec-Fetch-Dest": "embed"},
            {**FROM_SLACK, "Sec-Fetch-Dest": "empty"},
            {"Sec-Fetch-Site": "cross-site"},
            {"Sec-Fetch-Site": "cross-site", "Sec-Fetch-Mode": "navigate"},
            {"Sec-Fetch-Site": "cross-site", "Sec-Fetch-Dest": "document"},
            {**FROM_SLACK, "Sec-Fetch-Mode": "no-cors"},
            {**FROM_SLACK, "Sec-Fetch-Mode": "cors"},
        ]
        for headers in refused:
            for path in (f"{UI}/agents", "/login", "/"):
                response = await c.get(path, headers=headers)
                assert response.status_code == 403, (path, headers)
                assert "agents" not in response.text and "New agent" not in response.text


async def test_only_pages_are_open_to_a_cross_site_navigation(h):
    c = await h.signed_in(ROOT)
    async with using(c):
        token = await csrf_token(c)
        fields = f"user_id=U_NEW&role=creator&csrf={token}"
        form = {"Content-Type": "application/x-www-form-urlencoded", "Origin": CONSOLE_URL}
        posted = await c.post(f"{UI}/members", content=fields, headers={**form, **FROM_SLACK})
        assert posted.status_code == 403
        logout = await c.post("/logout", content=f"csrf={token}", headers={**form, **FROM_SLACK})
        assert logout.status_code == 403
        assert await h.members.get_member(TENANT, "U_NEW") is None
        for path in (f"/tenants/{TENANT}/agents", f"/tenants/{TENANT}/me"):
            response = await c.get(path, headers=FROM_SLACK)
            assert response.status_code == 403, path
        elsewhere = await c.get("/auth/slack/other", headers=FROM_SLACK)
        assert elsewhere.status_code == 403


async def test_other_tenants_data_is_not_reachable_through_a_session(h):
    await h.plane.add_agent(GLOBEX, ROOT, "globex-secret", helper_block())
    globex_events = len([e for e in h.audit.events if e.tenant_id == GLOBEX])
    c = await h.signed_in(OWNER)
    async with using(c):
        for path in (
            f"/ui/{GLOBEX}/agents",
            f"/ui/{GLOBEX}/agents/globex-secret",
            f"/ui/{GLOBEX}/agents/globex-secret/feedback",
            f"/ui/{GLOBEX}/settings",
        ):
            response = await c.get(path)
            assert response.status_code == 403 and "globex-secret" not in response.text
        token = await csrf_token(c)
        for path, fields in (
            (f"/ui/{GLOBEX}/members", {"user_id": "U_NEW", "role": "admin"}),
            (f"/ui/{GLOBEX}/settings/routing", {"default_agent": "it-helper"}),
            (f"/ui/{GLOBEX}/agents/globex-secret/by-itself/tr-0000000a/pause", {}),
        ):
            posted = await post(c, path, token, **fields)
            assert posted.status_code == 403, path
    assert await h.members.get_member(GLOBEX, "U_NEW") is None
    assert len([e for e in h.audit.events if e.tenant_id == GLOBEX]) == globex_events


# --- the creator feedback page --------------------------------------------------------

FEEDBACK = f"{UI}/agents/it-helper/feedback"
ASKER = "U_ASKER"
VOTER = "U_VOTER"
APPROVER = "U_APPROVER"


def seed_event(
    h,
    kind,
    *,
    tool=None,
    outcome="ok",
    output=None,
    conversation=None,
    version=1,
    at=None,
    approver=None,
    requester=ASKER,
    agent="it-helper",
    target=None,
):
    """One audit row of an agent, as the worker records it: IDs and hashes only."""
    h.audit.events.append(
        AuditEvent(
            tenant_id=TENANT,
            event_key=f"{TENANT}:seed:{len(h.audit.events)}",
            kind=kind,
            agent_id=agent,
            agent_version=version,
            requester_user_id=requester,
            identity=f"agent:{agent}",
            outcome=outcome,
            conversation_id=conversation,
            tool=tool,
            target=target,
            output_sha256=None if output is None else canonical_sha256(output),
            approver_user_id=approver,
            at=at if at is not None else datetime.now(UTC),
            seq=len(h.audit.events) + 1,
        )
    )


async def seed_turn(h, conversation, question, kind, **fields):
    """A stored question, then the audit row of the turn that answered it."""
    await h.history.append(
        TENANT, conversation, f"{conversation}:user", "user", [{"type": "text", "text": question}]
    )
    seed_event(h, kind, conversation=conversation, **fields)


async def seed_vote(h, vote, *, reason=None, voter=VOTER, answer_ts="1.1", age=None):
    await h.feedback.record_vote(
        AnswerFeedback(
            tenant_id=TENANT,
            conversation_id="c-vote",
            answer_ts=answer_ts,
            voter=voter,
            agent_id="it-helper",
            agent_version=1,
            vote=vote,
            reason=reason,
            at=h.clock() - age if age is not None else datetime.now(UTC),
        )
    )


@pytest.mark.parametrize("user", [OWNER, ADMIN2], ids=["the creator", "an admin"])
async def test_the_feedback_page_is_shown_to_the_agents_creator_and_admins(h, user):
    """Fails if the agent's creator or an admin cannot open the agent's feedback page."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await h.signed_in(user)
    async with using(c):
        page = await c.get(FEEDBACK)
    assert page.status_code == 200
    assert "Questions the agent could not answer" in page.text
    assert f'href="{UI}/agents/it-helper"' in page.text


CLOSE = f"{UI}/agents/it-helper/findings/close"
FAILURES = {"kind": "turn_failed", "subject": "failure"}


async def test_someone_who_may_not_open_an_agent_cannot_close_what_is_to_fix(h):
    """Fails if a creator can close a finding of an agent another creator made."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    for _ in range(5):
        seed_event(h, "notice", tool="failure", at=h.clock())
    other, owner = await h.signed_in(OTHER), await h.signed_in(OWNER)
    async with using(other), using(owner):
        refused = await post(other, CLOSE, await csrf_token(other), **FAILURES, why="fixed")
        page = html.unescape((await owner.get(FEEDBACK)).text)
    assert refused.status_code == 404
    assert "5 questions ended with an error." in page


async def test_closing_a_finding_twice_leaves_one_event_and_what_came_back(h):
    """Fails if a form sent twice closes what came back in between, or closing is not told
    on the Activity page, or a column's name is kept in the event."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())

    async def edited_cards(first: int) -> None:
        for number in range(first, first + 5):
            for revision, cell in enumerate(("a", "b"), start=1):
                row = {"sheet_id": "s", "columns": ["Salary"], "row": {"Salary": cell}}
                await h.content.put_draft(TENANT, f"t{number}", revision, row)
                h.content.draft_times[TENANT, f"t{number}", revision] = h.clock()
            seed_event(h, "approval", tool="append_row", at=h.clock())
            h.audit.events[-1] = replace(h.audit.events[-1], task_id=f"t{number}")

    said = 'People changed "Salary" on 5 of {} new sheet rows before approving.'
    form = {
        "kind": "card_edited",
        "subject": "append_row:Salary",
        "why": "fixed",
        "request_id": "a" * 32,
    }
    c, admin = await h.signed_in(OWNER), await h.signed_in(ROOT)
    async with using(c), using(admin):
        await edited_cards(1)
        assert said.format(5) in html.unescape((await c.get(FEEDBACK)).text)
        closed = await post(c, CLOSE, await csrf_token(c), **form)
        after = html.unescape((await c.get(closed.headers["location"])).text)
        h.clock.advance(seconds=60)
        await edited_cards(6)
        await post(c, CLOSE, await csrf_token(c), **form)
        back = html.unescape((await c.get(FEEDBACK)).text)
        activity = (await admin.get(f"{UI}/activity")).text
    assert "Salary" not in after
    assert 'changed "Salary" on 5 of' in back
    assert activity.count("closed something to fix in") == 1
    assert "Salary" not in activity


async def test_the_feedback_page_never_shows_who_asked_or_who_voted(h):
    """Fails if an asker's, voter's or approver's ID, or the agent identity, appears on the page."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await seed_turn(
        h, "c1", "how do I reset my password", "tool_call", tool="search_knowledge", output=NO_MATCH
    )
    await seed_turn(h, "c2", "what is the refund policy", "answer", output=NO_ANSWER)
    await seed_turn(h, "c3", "why did this fail", "notice", tool="failure")
    await seed_turn(
        h, "c4", "which items are mine", "tool_call", tool="search_items", outcome="error"
    )
    seed_event(h, "audience_refused", tool="health", conversation="c5")
    seed_event(h, "approval_closed", tool="declined", approver=APPROVER)
    seed_event(h, "write", tool="add_comment", outcome="error", approver=APPROVER)
    await seed_vote(h, "down", reason="cited the wrong page", voter=VOTER, answer_ts="1.1")
    await seed_vote(h, "up", voter="U_VOTER2", answer_ts="2.2")
    for n in range(5):
        await seed_turn(h, f"r{n}", "is Monday off", "answer", output=NO_ANSWER)
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(FEEDBACK)).text
    assert "how do I reset my password" in page  # the rows themselves rendered
    assert "cited the wrong page" in page
    assert "questions found no answer." in page and page.count("is Monday off") > 5
    for person in (ASKER, VOTER, "U_VOTER2", APPROVER, "agent:it-helper"):
        assert person not in page, person


async def test_a_question_older_than_retention_shows_the_count_not_the_text(h):
    """Fails if a question retention purged is shown as text, or a stored question is hidden."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await h.history.append(
        TENANT, "c-old", "c-old:user", "user", [{"type": "text", "text": "the purged question"}]
    )
    # Retention purged the old conversation's messages; the audit row is kept.
    del h.history.messages[(TENANT, "c-old")]
    del h.history.times[(TENANT, "c-old")]
    seed_event(
        h, "answer", output=NO_ANSWER, conversation="c-old", at=h.clock() - timedelta(days=100)
    )
    await seed_turn(h, "c-new", "the stored question", "answer", output=NO_ANSWER)
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(FEEDBACK, params={"days": "365"})).text
    assert "the purged question" not in page
    assert "the stored question" in page
    assert '<span class="muted">(2)</span>' in page
    assert "not stored" in page


@pytest.mark.parametrize(
    ("turns", "events", "votes", "expected", "absent"),
    [
        pytest.param(
            [
                ("c1", "q one", "tool_call", {"tool": "search_knowledge", "output": NO_MATCH}),
                ("c2", "q two", "answer", {"output": NO_ANSWER}),
            ],
            [("answer", {"output": "a real answer", "conversation": "c3"})],
            [],
            [
                '<span class="muted">(2)</span>',
                "no matching documents",
                "no answer",
                "q one",
                "q two",
                'data-conversation="c1"',
                'data-question-seq="1"',
                'data-agent-version="1"',
            ],
            ["a real answer"],
            id="unanswered",
        ),
        pytest.param(
            [
                ("c1", "q steps", "notice", {"tool": "step_limit"}),
                ("c2", "q failed", "notice", {"tool": "failure"}),
            ],
            [("notice", {"tool": "hand_off", "conversation": "c3"})],
            [],
            ['<span class="muted">(2)</span>', "step_limit", "failure", "q steps", "q failed"],
            ["hand_off"],
            id="failed_turns",
        ),
        pytest.param(
            [("c1", "q refused", "tool_call", {"tool": "search_items", "outcome": "error"})],
            [
                ("audience_refused", {"tool": "health", "conversation": "c2"}),
                ("tool_call", {"tool": "search_items", "conversation": "c3"}),
            ],
            [],
            [
                '<span class="muted">(2)</span>',
                "search_items",
                "grant check failed",
                "q refused",
                "not stored",
            ],
            [],
            id="refused",
        ),
        pytest.param(
            [],
            [
                ("approval_closed", {"tool": "declined", "approver": APPROVER}),
                ("approval_closed", {"tool": "expired"}),
                ("approval", {"tool": "add_comment"}),
            ],
            [],
            ['<span class="muted">(2)</span>', "declined", "expired"],
            ["add_comment"],
            id="approvals_closed",
        ),
        pytest.param(
            [],
            [
                ("write", {"tool": "add_comment", "outcome": "error"}),
                ("write", {"tool": "create_item", "outcome": "error"}),
                ("write", {"tool": "create_item", "outcome": "ok"}),
            ],
            [],
            ['<span class="muted">(2)</span>', "add_comment", "create_item"],
            [],
            id="writes_failed",
        ),
        pytest.param(
            [],
            [],
            [
                ("down", "wrong source", "1.1", None),
                ("down", None, "2.2", None),
                ("up", None, "3.3", None),
                ("down", "old reason", "4.4", timedelta(days=40)),
            ],
            [
                '<span class="muted">(2)</span>',
                "wrong source",
                "No reason given",
                "1 helpful, 2 not helpful",
            ],
            ["old reason"],
            id="votes",
        ),
    ],
)
async def test_each_feedback_section_shows_its_rows_and_count(
    h, turns, events, votes, expected, absent
):
    """Fails if a section hides a seeded row, counts one it should not, or loses its count."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    for conversation, question, kind, fields in turns:
        await seed_turn(h, conversation, question, kind, **fields)
    for kind, fields in events:
        seed_event(h, kind, **fields)
    for vote, reason, answer_ts, age in votes:
        await seed_vote(h, vote, reason=reason, answer_ts=answer_ts, age=age)
    c = await h.signed_in(OWNER)
    async with using(c):
        response = await c.get(FEEDBACK)
    assert response.status_code == 200
    for text in expected:
        assert text in response.text, text
    for text in absent:
        assert text not in response.text, text


@pytest.mark.parametrize(
    ("raw", "days"),
    [
        ("30", 30),
        ("90", 90),
        ("365", 365),
        ("", 30),
        ("7", 30),
        ("x", 30),
        ("0", 30),
        ("-30", 30),
        ("90.0", 30),
    ],
)
async def test_the_feedback_window_is_one_of_the_fixed_choices(h, raw, days):
    """Fails if the days parameter selects a window outside the fixed choices, or the selection does not take effect."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    seed_event(
        h, "answer", output=NO_ANSWER, conversation="c-old", at=h.clock() - timedelta(days=40)
    )
    await seed_turn(h, "c-new", "the recent question", "answer", output=NO_ANSWER)
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(FEEDBACK, params={"days": raw})).text
    assert days in FEEDBACK_DAYS
    assert f'<option value="{days}" selected>' in page
    total = 2 if days >= 90 else 1
    assert f'<span class="muted">({total})</span>' in page


# --- people and channels by name ------------------------------------------------------

NAMES = {ROOT: "Robin Root", ADMIN2: "Ada Admin", OWNER: "Olive Owner"}


def directory(names=NAMES, cls=FakeSlack) -> FakeSlack:
    slack = cls()
    slack.users = {u: SlackUser(u, TEAM, display_name=n) for u, n in names.items()}
    return slack


async def named_harness(slack, **options) -> ConsoleHarness:
    harness = ConsoleHarness(slack_for=fake_slack_for(slack), **options)
    await harness.seed_members()
    return harness


def looked_up(slack) -> list[str]:
    return [kw["user_id"] for name, kw in slack.calls if name == "user_info"]


def named(user_id: str) -> str:
    return f'<span title="{user_id}">{NAMES[user_id]}</span>'


@pytest.mark.parametrize(
    "path, expected",
    [
        ("agents", [named(OWNER)]),
        ("agents/it-helper", [named(OWNER), named(ROOT)]),
        ("agents/it-helper/versions/1", [named(OWNER), named(ROOT)]),
        ("members", [named(ROOT), named(OWNER)]),
        ("switches", [named(ROOT)]),
        (
            "audit",
            [
                f'Olive Owner <small class="muted">{OWNER}</small>',
                f'Robin Root <small class="muted">{ROOT}</small>',
            ],
        ),
    ],
    ids=["agents", "agent", "version", "members", "switches", "audit"],
)
async def test_a_page_names_the_people_on_it_and_keeps_their_ids_in_reach(path, expected):
    """Fails if a page shows a person, or the signed-in user, as a bare Slack ID when
    Slack can name them, or drops the ID altogether."""
    h = await named_harness(directory())
    await make_pending(h)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    await h.plane.turn_off(TENANT, ROOT, "writes")
    seed_event(h, "write", approver=ROOT)
    h.audit.events[-1] = replace(h.audit.events[-1], requester_user_id=OWNER)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        page = await c.get(f"{UI}/{path}")
    assert page.status_code == 200
    assert named(ADMIN2) in page.text  # the signed-in user, in the header
    for fragment in expected:
        assert fragment in page.text, fragment


class HangingSlack(FakeSlack):
    async def user_info(self, user_id):
        await asyncio.Event().wait()


@pytest.mark.parametrize("failure", ["error", "hang"])
async def test_a_page_renders_with_ids_when_slack_cannot_name_people(failure):
    """Fails if a Slack error, or a lookup that never returns, breaks or stalls a page
    instead of leaving the IDs."""
    slack = directory(cls=HangingSlack if failure == "hang" else FakeSlack)
    if failure == "error":
        slack.fail_lookups(SlackLookupError("ratelimited", transient=True))
    h = await named_harness(slack, name_lookup_seconds=0.05)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        async with asyncio.timeout(10):
            page = await c.get(f"{UI}/members")
    assert page.status_code == 200
    assert f'<div class="grow">{OWNER}' in page.text
    assert "Olive Owner" not in page.text


async def test_a_name_is_looked_up_once_until_it_expires():
    """Fails if a second page view inside the expiry asks Slack again, or a view after it
    keeps the old name."""
    slack = directory()
    h = await named_harness(slack)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        await c.get(f"{UI}/members")
        await c.get(f"{UI}/members")
        assert looked_up(slack).count(OWNER) == 1
        slack.users[OWNER] = SlackUser(OWNER, TEAM, display_name="Olive Renamed")
        h.clock.advance(minutes=11)
        page = await c.get(f"{UI}/members")
    assert "Olive Renamed" in page.text
    assert looked_up(slack).count(OWNER) == 2


async def test_a_cached_name_never_reaches_another_tenant():
    """Fails if a name cached for one tenant is shown for the same user ID in another."""
    theirs = {TENANT: directory({OWNER: "Acme Name"}), GLOBEX: directory({OWNER: "Globex Name"})}

    async def slack_for(tenant_id):
        return theirs[tenant_id]

    h = ConsoleHarness(slack_for=slack_for)
    seen = {}
    for tenant in (TENANT, GLOBEX):
        names = h.plane.page_names(tenant)
        await names.resolve(users=[OWNER])
        seen[tenant] = names.users
    assert seen == {TENANT: {OWNER: "Acme Name"}, GLOBEX: {OWNER: "Globex Name"}}


async def test_a_yaml_import_reads_imported_and_is_never_sent_to_slack():
    """Fails if "import:yaml" is looked up in Slack or shown raw."""
    slack = directory()
    h = await named_harness(slack)
    await h.members.add_member(TENANT, "U_SEEDED", "creator", "import:yaml")
    c = await h.signed_in(ADMIN2)
    async with using(c):
        page = (await c.get(f"{UI}/members")).text
    assert '<span title="import:yaml">Imported</span>' in page
    assert "U_SEEDED" in looked_up(slack)  # the page's people were looked up
    assert "import:yaml" not in looked_up(slack)


@pytest.mark.parametrize("path", ["agents/it-helper", "agents/it-helper/versions/1"])
async def test_a_channel_the_app_can_list_shows_by_name_and_another_keeps_its_id(path):
    """Fails if a channel the app is in shows as a bare ID, or one it cannot list loses it."""
    slack = directory()
    slack.channels = {"C_OPS": "ops"}
    h = await named_harness(slack)
    definition = helper_block() | {"audience": {"channels": ["C_OPS", "C_PRIVATE"]}}
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition)
    await h.pauses.open_pause(TENANT, "it-helper", "C_OPS", "guest_joined", h.clock())
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(f"{UI}/{path}")).text
    assert '<code title="C_OPS">#ops</code>' in page
    if "versions" in path:
        assert "<code>C_PRIVATE</code>" in page


async def test_an_admin_reads_a_channel_change_by_name():
    """Fails if the changes an admin reviews name a listed channel by its ID."""
    slack = directory()
    slack.channels = {"C_OPS": "ops"}
    h = await named_harness(slack)
    definition = helper_block() | {"audience": {"channels": ["C_OPS"]}}
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition)
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        page = (await c.get(VERSION)).text
    assert ("added", "channel #ops", True) in changes_in(page)


# --- how far each granted page has been read ----------------------------------------


async def make_page_draft(h):
    """An owner's draft of an agent granted one Notion page."""
    block = knowledge_agents_dict()["agents"]["it-helper"]
    block["grants"]["notion"]["databases"] = []
    await h.agents.create_agent(TENANT, "it-helper", block, OWNER)


NOT_CHOSEN = "Not read yet. Choose it from Notion first."


def unused_picker() -> Picker:
    """A console with "Choose from Notion"; rendering a version page calls Notion nowhere."""
    config = PickerConfig("made-up-client", "made-up-secret")
    transport = httpx.MockTransport(lambda _request: httpx.Response(404))
    return Picker(config, HttpNotionOAuth(config, transport))


@pytest.mark.parametrize(
    ("picker", "picked", "state", "pages", "failed", "age_days", "line"),
    [
        (True, False, "done", 2, 0, 0, NOT_CHOSEN),
        (True, True, None, 0, 0, 0, "Waiting to start"),
        (True, True, None, 0, 0, 8, "Not read: this version has not changed for 7 days."),
        (True, True, "reading", 14, 0, 0, "Reading… 14 pages so far"),
        (True, True, "done", 1, 0, 0, "Read: 1 page"),
        (True, True, "done", 22, 1, 0, "Read: 22 pages, 1 could not be read"),
        (True, True, "failed", 0, 0, 0, "Couldn't be read. It will be tried again tonight."),
        (False, False, "done", 2, 0, 0, "Read once an admin publishes it"),
        (True, True, "full", 22, 0, 0, f"22 pages read. {CONTENT_FULL_TEXT}"),
    ],
    ids=[
        "typed-not-chosen",
        "waiting",
        "gone-stale",
        "reading",
        "read",
        "partly",
        "failed",
        "no-picker",
        "content-limit",
    ],
)
async def test_a_version_page_says_how_far_each_granted_page_is_read(
    picker, picked, state, pages, failed, age_days, line
):
    """Fails if a page's line is wrong for its state, a scope ID is shown, or a page typed
    into a draft and never chosen shows anything of another read of it."""
    h = ConsoleHarness(picker=unused_picker() if picker else None)
    await h.seed_members()
    await make_page_draft(h)
    scope = ids.knowledge_scope(ROOT_A)
    if picked:
        await h.plane.record_grant_picks(
            TENANT, OWNER, "it-helper", 1, [PickedObject(ROOT_A, "page")]
        )
    if state == "full":
        await h.knowledge_reads.mark_full(TENANT, scope, "notion", h.clock())
    elif state:
        await h.knowledge_reads.put(
            KnowledgeRead(TENANT, scope, "notion", state, h.clock(), failed_items=failed)
        )
    for n in range(pages):
        await h.knowledge.replace_page(TENANT, scope, f"p{n}", "T", "u", "h", [])
    if age_days:
        h.clock.now = datetime.now(UTC) + timedelta(days=age_days)

    c = await h.signed_in(OWNER)
    async with using(c):
        page = html.unescape((await c.get(VERSION)).text)

    assert f"<dt>IT wiki</dt><dd>{line}</dd>" in page
    assert scope not in page


async def test_read_progress_is_refused_to_a_creator_of_another_agent(h):
    """Fails if a creator can ask how far another creator's granted pages are read."""
    await make_page_draft(h)

    with pytest.raises(Forbidden):
        await h.plane.read_progress(TENANT, OTHER, "it-helper", 1)


# --- a long list of agents, and one page to approve from -----------------------------


async def test_a_long_list_of_agents_is_paged_searched_and_led_by_what_waits(h):
    """Fails if a change that waits for the admin is not first, a page shows every agent, an
    agent is on no page, the search does not find one by what it does, or the groups count
    agents that were not searched for."""
    for n in range(45):
        block = helper_block() | {"name": f"Agent {n:02}", "description": f"Does job {n:02}."}
        await make_published(h.agents, f"a{n:02}", block)
    await h.plane.new_draft(TENANT, ROOT, "a44")
    await h.plane.submit_version(TENANT, ROOT, "a44", 2)

    c = await h.signed_in(ROOT)
    async with using(c):
        pages = [(await c.get(f"{UI}/agents?page={n}")).text for n in (1, 2, 3)]
        found = (await c.get(f"{UI}/agents?q=job+31")).text
        both = (await c.get(f"{UI}/agents?q=job+4")).text

    shown = [re.findall(r'data-agent="(\w+)"', page) for page in pages]
    assert shown[0][0] == "a44" and f'href="{UI}/agents/a44/versions/2"' in pages[0]
    assert [len(ids) for ids in shown] == [20, 20, 5]
    assert sorted(agent for page in shown for agent in page) == [f"a{n:02}" for n in range(45)]
    assert re.findall(r'data-agent="(\w+)"', found) == ["a31"]
    assert "Needs you" not in found and "Everything else" not in found
    assert "Needs you (1)" in both and "Everything else (4)" in both


async def test_an_approver_sees_every_widening_line_and_warning_before_the_button(h):
    """Fails if a line that gives more access, a warning or the count of people is folded
    away, comes after the publish button, or is missing, or if instructions of any length come
    before who it will answer."""
    await make_published(h.agents)
    await h.plane.new_draft(TENANT, ROOT, "it-helper")
    block = helper_block() | {"system_prompt": "Help.\u200b", "audience": {"channels": ["C_OPS"]}}
    block["actions"] = ["create_item"]
    block["grants"]["notion"]["pages"] = [
        {"id": f"{n:032x}", "name": f"Page {n}"} for n in range(1, 51)
    ]
    await edit_now(h.plane, ROOT, 2, block)
    await h.plane.submit_version(TENANT, ROOT, "it-helper", 2)
    review = await h.plane.version_review(TENANT, ROOT, "it-helper", 2)
    expected = sum(change.widens for change in review.diff.changes)

    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"{UI}/agents/it-helper/versions/2")).text

    before = without_folds(page).split(">Publish</button>")[0]
    widening = [words for _, words, widens in changes_in(before) if widens]
    assert len(widening) == expected
    assert {f"Notion page and all under it 'Page {n}'" for n in range(1, 51)} <= set(widening)
    assert 'name="widening"' in before
    assert "contains hidden characters" in before
    assert "This version has no test run yet." in before
    assert "Nobody can use it by direct message." in before
    assert before.index('id="audience"') < before.index('id="instructions"')
