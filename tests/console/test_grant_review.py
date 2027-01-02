"""What an admin sees of a grant before publishing, and the Notion picker.

Fakes only: the in-memory plane, FakeNotionAPI and an httpx MockTransport for Notion's OAuth
and search endpoints.
"""

import copy
import json
import re
from dataclasses import replace
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from agentos.access_diff import WideningNotAcknowledged, diff_access
from agentos.audience import EffectiveAudience
from agentos.config import LEGACY_ACTIONS, ApprovalPolicy, DriveGrant, NotionPageGrant
from agentos.connectors.manifest import TOOLS
from agentos.connectors.notion import normalize_id
from agentos.control_api import create_app
from agentos.creator_access import (
    CANNOT_VERIFY,
    LOST,
    VERIFIED,
    AccessResult,
    InMemoryCreatorAccessStore,
)
from agentos.grant_picks import GrantNotPicked
from agentos.notion_picker import HttpNotionOAuth, Picker, PickerConfig
from agentos.tenant_store import InMemoryTenantStore
from tests.conftest import DB_ID, TENANT, agents_dict, parse_agents_config
from tests.helpers.agents import edit_now, helper_block, make_published
from tests.helpers.console_harness import (
    OTHER,
    OWNER,
    ROOT,
    ConsoleHarness,
    access_shown,
    changes_in,
    csrf_token,
    forwarded_to,
    part_in,
    post,
    using,
)
from tests.helpers.control_api import JSON
from tests.helpers.drive import (
    DRIVE_FOLDER,
    DRIVE_SECTION,
    DRIVE_SHEET,
    DRIVE_TEMPLATE,
    TEMPLATE_FOLDER,
    TEMPLATE_PLAIN_FOLDER,
    template_grant_block,
)

API = f"/tenants/{TENANT}"
VERSION = f"/ui/{TENANT}/agents/it-helper/versions/1"
PAGE = "cccccccc-0000-0000-0000-000000000001"
USER_TOKEN = "ntn_user_token_for_the_picker_test"


class Admin:
    def __init__(self, user: str):
        self.user = user

    async def actor(self, request) -> str:
        return self.user


@pytest.fixture
async def h():
    harness = ConsoleHarness()
    await harness.seed_members()
    return harness


def api_client(h: ConsoleHarness, user: str) -> httpx.AsyncClient:
    app = create_app(h.plane, h.tenants, Admin(user))
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8100", headers=JSON
    )


async def pending(h, definition=None, version_agent="it-helper"):
    await h.plane.add_agent(TENANT, OWNER, version_agent, definition or helper_block())
    await h.plane.submit_version(TENANT, OWNER, version_agent, 1)


async def publish_first(h):
    await pending(h)
    sha = (await h.agents.get_version(TENANT, "it-helper", 1)).definition_sha256
    await h.plane.publish_version(
        TENANT, ROOT, "it-helper", 1, reviewed_sha256=sha, acknowledge_widening=True
    )


async def second_version(h, change):
    """The next version of it-helper with ``change`` applied to the definition, submitted.

    Made in the store: a test may need two open at once, as data from before one open
    version per agent holds."""
    draft = await h.agents.create_draft(TENANT, "it-helper", OWNER)
    definition = copy.deepcopy(draft.definition)
    change(definition)
    await edit_now(h.plane, OWNER, draft.version, definition)
    await h.plane.submit_version(TENANT, OWNER, "it-helper", draft.version)
    return draft.version


def add_page_grant(definition):
    definition["grants"]["notion"]["pages"] = [{"id": PAGE, "name": "Handbook"}]


async def hash_of(h, version: int) -> str:
    return (await h.agents.get_version(TENANT, "it-helper", version)).definition_sha256


# --- the live title and the label ----------------------------------------------------


@pytest.mark.parametrize(
    ("live_title", "warns"), [("HR salaries", True), ("  it   REQUESTS ", False)]
)
async def test_a_label_that_differs_from_the_live_title_is_flagged(h, live_title, warns):
    """Fails if the admin is not told that the creator's label names something other than
    what the ID points at, on the version page or in the API, or is warned about a mere
    difference in case and spacing."""
    h.notion.set_database_info(DB_ID, live_title, {"type": "workspace"})
    await pending(h)
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(VERSION)).text
    async with api_client(h, ROOT) as api:
        review = (await api.get(f"{API}/agents/it-helper/versions/1/review")).json()
    [grant] = review["grants"]
    assert grant["live_title"] == live_title and grant["parent"] == "workspace"
    assert grant["label_differs"] is warns
    assert ("does not match the live title" in page) is warns
    assert live_title.strip() in page.replace("&#39;", "'")


async def test_a_page_grant_shows_its_parent(h):
    """Fails if the first ancestor of a granted page is not named to the admin."""
    h.notion.add_free_page("dddddddd-0000-0000-0000-000000000001", "Company wiki")
    h.notion.add_free_page(
        PAGE, "Handbook", {"type": "page_id", "page_id": "dddddddd-0000-0000-0000-000000000001"}
    )
    definition = helper_block()
    add_page_grant(definition)
    await pending(h, definition)
    async with api_client(h, ROOT) as api:
        review = (await api.get(f"{API}/agents/it-helper/versions/1/review")).json()
    page_grant = next(g for g in review["grants"] if g["kind"] == "page")
    assert page_grant["live_title"] == "Handbook"
    assert page_grant["parent"] == "page 'Company wiki'"


# --- the diff and the widening box ---------------------------------------------------

BASE = EffectiveAudience(True, ("C111",), False, (), False)


@pytest.mark.parametrize(
    ("grant_change", "audience", "widens"),
    [
        ("add_page", BASE, True),
        ("add_page_with_the_id_of_the_database", BASE, True),
        ("add_drive_folder", BASE, True),
        ("add_drive_sheet", BASE, True),
        ("sheet_changed_tab", BASE, True),
        ("add_drive_template", BASE, True),
        ("template_changed_folder", BASE, True),
        ("add_drive_section", BASE, True),
        ("section_changed_heading", BASE, True),
        ("other_properties", BASE, True),
        ("none", replace(BASE, channels=("C111", "C222")), True),
        ("none", replace(BASE, dm_everyone=True), True),
        ("none", replace(BASE, dm_user_groups=("S123",)), True),
        ("none", replace(BASE, guests=True), True),
        ("none", replace(BASE, any_unmapped_channel=True), True),
        ("add_action", BASE, True),
        ("remove_action", BASE, False),
        ("legacy_equals_explicit_list", BASE, False),
        ("remove_database", BASE, False),
        ("relabel", BASE, False),
        ("none", replace(BASE, channels=()), False),
        ("specialist_named", BASE, False),
        ("none", BASE, False),
    ],
)
def test_which_changes_widen_access(grant_change, audience, widens):
    """Fails if a new grant (a Drive folder, sheet, template or section included), other
    properties (a sheet's tab, a template's folder or a section's heading included), a new
    channel, wider direct messages or guests, or a newly chosen action, do not count as
    widening, or if a removal, a removed action, a relabel, no change, or a legacy version
    against an explicit list equal to what it offered does."""
    old = parse_agents_config(agents_dict()).agents["it-helper"]
    new = copy.deepcopy(old)
    if grant_change == "add_page":
        new.grants.notion_pages.append(NotionPageGrant(PAGE, "Handbook"))
    elif grant_change == "add_page_with_the_id_of_the_database":
        new.grants.notion_pages.append(NotionPageGrant(DB_ID, "IT requests"))
    elif grant_change == "add_drive_folder":
        new.grants.drive.append(DriveGrant(DRIVE_FOLDER, "Team folder", "folder"))
    elif grant_change == "add_drive_sheet":
        new.grants.drive.append(
            DriveGrant(DRIVE_SHEET, "Roster", "sheet", tab="Q1", columns=("name", "role"))
        )
    elif grant_change == "sheet_changed_tab":
        old.grants.drive.append(
            DriveGrant(DRIVE_SHEET, "Roster", "sheet", tab="Q1", columns=("name", "role"))
        )
        new.grants.drive.append(
            DriveGrant(DRIVE_SHEET, "Roster", "sheet", tab="Q2", columns=("name", "role"))
        )
    elif grant_change == "add_drive_template":
        new.grants.drive.append(
            DriveGrant(
                DRIVE_TEMPLATE,
                "Offer template",
                "template",
                folder_id=TEMPLATE_FOLDER,
                blanks=("name", "role"),
            )
        )
    elif grant_change == "template_changed_folder":
        old.grants.drive.append(
            DriveGrant(
                DRIVE_TEMPLATE,
                "Offer template",
                "template",
                folder_id=TEMPLATE_FOLDER,
                blanks=("name", "role"),
            )
        )
        new.grants.drive.append(
            DriveGrant(
                DRIVE_TEMPLATE,
                "Offer template",
                "template",
                folder_id=TEMPLATE_PLAIN_FOLDER,
                blanks=("name", "role"),
            )
        )
    elif grant_change == "add_drive_section":
        new.grants.drive.append(
            DriveGrant(
                DRIVE_SECTION, "VPN guide", "section", doc_id=DRIVE_SECTION, heading="Status"
            )
        )
    elif grant_change == "section_changed_heading":
        old.grants.drive.append(
            DriveGrant(
                DRIVE_SECTION, "VPN guide", "section", doc_id=DRIVE_SECTION, heading="Status"
            )
        )
        new.grants.drive.append(
            DriveGrant(
                DRIVE_SECTION, "VPN guide", "section", doc_id=DRIVE_SECTION, heading="Overview"
            )
        )
    elif grant_change == "specialist_named":
        new.specialists = ["hr"]  # where the specialist answers is judged on its own
    elif grant_change == "add_action":
        old.actions, new.actions = frozenset(), frozenset({"create_item"})
    elif grant_change == "remove_action":
        old.actions, new.actions = frozenset({"create_item"}), frozenset()
    elif grant_change == "legacy_equals_explicit_list":
        new.actions = LEGACY_ACTIONS
    elif grant_change == "other_properties":
        new.grants.notion_databases[0].status_prop_id = "other-status"
    elif grant_change == "remove_database":
        new.grants.notion_databases.clear()
    elif grant_change == "relabel":
        new.grants.notion_databases[0].name = "Tickets"
    assert diff_access(old, new, BASE, audience, TOOLS).widens is widens


def _set_database(**changes):
    def change(agent):
        agent.grants.notion_databases[0] = replace(agent.grants.notion_databases[0], **changes)

    return change


def _with_drive(kind, **changes):
    """The version with one Drive grant, its settings ``changes``."""
    ids = {"sheet": DRIVE_SHEET, "section": DRIVE_SECTION}
    base = {"sheet": {"tab": "Q1"}, "section": {"doc_id": DRIVE_SECTION, "heading": "Status"}}

    def change(agent):
        agent.grants.drive = [DriveGrant(ids[kind], "Roster", kind, **base[kind] | changes)]

    return change


def _set(name, value):
    return lambda agent: setattr(agent, name, value)


def _template(folder_id):
    folders = [
        DriveGrant(DRIVE_FOLDER, "Old folder", "folder"),
        DriveGrant(TEMPLATE_FOLDER, "Team folder", "folder"),
    ]
    template = DriveGrant(DRIVE_TEMPLATE, "Offer template", "template", folder_id=folder_id)
    return lambda agent: setattr(agent.grants, "drive", [*folders, template])


@pytest.mark.parametrize(
    ("before", "after", "line"),
    [
        (
            _template(DRIVE_FOLDER),
            _template(TEMPLATE_FOLDER),
            (
                f"New Docs from 'Offer template' (ID {DRIVE_TEMPLATE}) go in 'Team folder' (ID {TEMPLATE_FOLDER}), "
                f"before in 'Old folder' (ID {DRIVE_FOLDER})"
            ),
        ),
        (
            _template(DRIVE_FOLDER),
            _template(TEMPLATE_PLAIN_FOLDER),
            (
                f"New Docs from 'Offer template' (ID {DRIVE_TEMPLATE}) go in the folder with the ID {TEMPLATE_PLAIN_FOLDER}, "
                f"before in 'Old folder' (ID {DRIVE_FOLDER})"
            ),
        ),
        (
            _set_database(status_prop="Status", status_prop_id="ab"),
            _set_database(status_prop="State", status_prop_id="cd"),
            (
                f"In the list 'IT requests' (ID {normalize_id(DB_ID)}), the status column is 'State' (ID cd), "
                "before 'Status' (ID ab)"
            ),
        ),
        (
            _with_drive("section"),
            _with_drive("section", heading="Overview"),
            f"In 'Roster' (ID {DRIVE_SECTION}) it may replace the section under 'Overview', before under 'Status'",
        ),
        (
            _with_drive("sheet", columns=("Name, Email",)),
            _with_drive("sheet", columns=("Name", "Email")),
            (
                f"New rows in 'Roster' (ID {DRIVE_SHEET}) fill the columns 'Name, Email', "
                "before the columns '\"Name, Email\"'"
            ),
        ),
        (
            _with_drive("sheet", columns=("Full  name",)),
            _with_drive("sheet", columns=("Full name",)),
            (
                f"New rows in 'Roster' (ID {DRIVE_SHEET}) fill the columns 'Full name', "
                "before the columns '\"Full  name\"'"
            ),
        ),
        (
            _with_drive("sheet"),
            _with_drive("sheet", columns=("Name",)),
            (
                f"New rows in 'Roster' (ID {DRIVE_SHEET}) fill the columns 'Name', "
                "before columns not read yet"
            ),
        ),
        (
            _set_database(done_values=["Done, Closed"]),
            _set_database(done_values=["Done", "Closed"]),
            "statuses that count as done in 'IT requests': now Done, Closed (was \"Done, Closed\")",
        ),
        (
            _set_database(),
            _set_database(name="Tickets"),
            f"'IT requests' is now called 'Tickets' here (ID {normalize_id(DB_ID)})",
        ),
    ],
    ids=[
        "a granted folder",
        "a folder it was not granted",
        "a list column",
        "a heading",
        "one column that reads as two",
        "a column with a second space",
        "columns not read yet",
        "one done status that reads as two",
        "a new name",
    ],
)
def test_what_a_grant_is_pointed_at_changes_in_plain_words(before, after, line):
    """Fails if an approver is shown raw part names and bare IDs for where a grant now points,
    or is not shown the IDs of a changed target."""
    old = parse_agents_config(agents_dict()).agents["it-helper"]
    before(old)
    new = copy.deepcopy(old)
    after(new)
    assert [c.plain or c.what for c in diff_access(old, new, BASE, BASE, TOOLS).changes] == [line]


GROUPS = replace(BASE, dm_user_groups=("S1", "S2"))


@pytest.mark.parametrize(
    ("before", "after", "old_audience", "audience", "line"),
    [
        (None, _set("specialists", ["hr"]), BASE, BASE, "agents it may hand over to: now hr"),
        (None, _set("description", "Pays"), BASE, BASE, "what it is for: now Pays (was none)"),
        (
            None,
            _set("approval", ApprovalPolicy(expires_after_hours=5)),
            BASE,
            BASE,
            "an unanswered approval expires: now 5 (was 72)",
        ),
        (
            None,
            _set_database(done_values=["Done", "Won't do"]),
            BASE,
            BASE,
            "count as done in 'IT requests': now Done, Won't do (was Done)",
        ),
        (
            _with_drive("sheet"),
            _with_drive("sheet", header_row=3, first_column="B"),
            BASE,
            BASE,
            "where the header of sheet 'Roster' starts: now B3 (was A1)",
        ),
        (
            _with_drive("section", marker="HEADING_1"),
            _with_drive("section", marker="HEADING_2"),
            BASE,
            BASE,
            "heading of section 'Roster': now HEADING_2 (was HEADING_1)",
        ),
        (
            None,
            _set_database(status_prop_id="p-new", status_prop="State"),
            BASE,
            BASE,
            "status column is 'State' (was 'Status')",
        ),
        (
            _set_database(status_prop_id="p-old"),
            _set_database(status_prop_id="p-new"),
            BASE,
            BASE,
            "status column is another 'Status' (ID p-new, was p-old)",
        ),
        (
            None,
            _set("name", "IT helper"),
            GROUPS,
            replace(BASE, dm_user_groups=("S1",)),
            "removed: direct messages for user group S2",
        ),
        (
            None,
            _set("name", "IT helper"),
            replace(BASE, any_unmapped_channel=True),
            BASE,
            "removed: every channel the tenant file does not map",
        ),
    ],
)
def test_a_changed_setting_is_listed(before, after, old_audience, audience, line):
    """Fails if a setting that changes what the agent does, or a place it no longer answers,
    is missing from what the approver is shown, or does not say what it was."""
    old = parse_agents_config(agents_dict()).agents["it-helper"]
    if before is not None:
        before(old)
    new = copy.deepcopy(old)
    after(new)

    [change] = diff_access(old, new, old_audience, audience, TOOLS).changes

    assert line in change.text()


@pytest.mark.parametrize(
    ("hr_audience", "front_specialists", "mapped", "where"),
    [
        (None, ["hr"], {}, "every channel the tenant file does not map"),
        (None, ["hr"], {"C0FRONT": "it-helper", "C0OTHER": "hr"}, "channel C0FRONT"),
        ({"dm": "everyone"}, ["hr"], {}, None),
        (None, [], {}, None),
    ],
)
async def test_naming_a_specialist_that_then_answers_in_more_places_needs_the_tick(
    h, hr_audience, front_specialists, mapped, where
):
    """Fails if listing an agent with no audience of its own under the default agent, which
    lets it answer wherever that one does, publishes without the acknowledgement or does not
    say where; or if a specialist whose reach stays the same asks for it."""
    h.tenants.get(TENANT).channels.update(mapped)
    await publish_first(h)
    hr = helper_block() | {"description": "HR questions", "actions": []}
    if hr_audience is not None:
        hr["audience"] = hr_audience
    await h.plane.add_agent(TENANT, OWNER, "hr", hr)
    await h.plane.submit_version(TENANT, OWNER, "hr", 1)
    await h.plane.publish_version(TENANT, ROOT, "hr", 1, acknowledge_widening=True)
    version = await second_version(h, lambda d: d.update(specialists=front_specialists))

    if where:
        words = f"agent 'hr', which this one may hand over to, will also answer in {where}(;|\\.)"
        with pytest.raises(WideningNotAcknowledged, match=words):
            await h.plane.publish_version(TENANT, ROOT, "it-helper", version)
    await h.plane.publish_version(
        TENANT, ROOT, "it-helper", version, acknowledge_widening=where is not None
    )

    assert (await h.agents.get_version(TENANT, "it-helper", version)).status == "published"


@pytest.mark.parametrize("surface", ["console", "api", "api without the digest"])
async def test_an_acknowledgement_covers_only_the_reach_that_was_shown(h, surface):
    """Fails if a tick given before a specialist was published also approves where that
    specialist will now answer, if the refusal does not say to look again and show it, or if
    the approver who then looked cannot publish."""
    own = {"audience": {"channels": ["C0FRONT"], "dm": "everyone"}, "actions": []}
    h.tenants.get(TENANT).channels.update({"C0FRONT": "it-helper"})
    await pending(h, helper_block() | own)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1, acknowledge_widening=True)
    version = await second_version(
        h, lambda d: d.update(specialists=["hr"], actions=["create_item"])
    )
    path = f"/agents/it-helper/versions/{version}"
    api = api_client(h, ROOT)
    browser = await h.signed_in(ROOT)
    async with api, using(browser):
        csrf = await csrf_token(browser)

        async def look() -> dict:
            read = (await api.get(f"{API}{path}/review")).json()
            page = (await browser.get(f"/ui/{TENANT}{path}")).text
            assert f'name="reviewed_access" value="{read["access_sha256"]}"' in page
            return {
                "definition_sha256": await hash_of(h, version),
                "reviewed_published": read["published"],
                "reviewed_access": read["access_sha256"],
            }

        async def publish(seen: dict):
            if surface == "console":
                return await post(
                    browser, f"/ui/{TENANT}{path}/publish", csrf, widening="yes", **seen
                )
            if surface == "api without the digest":
                seen = {k: v for k, v in seen.items() if k != "reviewed_access"}
            return await api.post(
                f"{API}{path}/publish", json={**seen, "acknowledge_widening": True}
            )

        seen = await look()
        await pending(h, helper_block() | {"description": "HR", "actions": []}, "hr")
        await h.plane.publish_version(TENANT, ROOT, "hr", 1, acknowledge_widening=True)

        refused = await publish(seen)

        assert refused.status_code == 409
        assert (await h.agents.get_version(TENANT, "it-helper", version)).status == "pending"
        if surface == "console":
            again = "What this agent can reach changed since you opened this page. Look again."
            assert again in refused.text
            assert "will also answer in channel" in refused.text
        else:
            assert "send its access_sha256 as reviewed_access" in refused.json()["error"]
        surface = "console" if surface == "console" else "api"
        assert (await publish(await look())).status_code in (200, 303)
    assert (await h.agents.get_version(TENANT, "it-helper", version)).status == "published"


@pytest.mark.parametrize("surface", ["console", "api", "api without the digest"])
@pytest.mark.parametrize("change", [{"actions": ["create_item"]}, {"max_steps": 3}])
async def test_a_channel_routed_after_the_review_asks_to_look_again(change, surface):
    """Fails if a version is published into a channel routed to its agent after the approver
    looked, whether or not it widens anything, or if looking again shows the old channels or
    leaves the approver refused, because the page reads settings the publish does not."""
    raw = agents_dict() | {"admins": [ROOT]}
    # An hour's cache: a page that read it would show the channels of the first look.
    h = ConsoleHarness(
        tenant_store=InMemoryTenantStore(parse_agents_config(raw)), directory_ttl=3600
    )
    await h.seed_members()
    await pending(h, helper_block() | {"actions": []})
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1, acknowledge_widening=True)
    version = await second_version(h, lambda d: d.update(change))
    path = f"/agents/it-helper/versions/{version}"
    app = create_app(h.plane, h.plane._tenants, Admin(ROOT))
    api = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8100", headers=JSON
    )
    browser = await h.signed_in(ROOT)

    async with api, using(browser):
        csrf = await csrf_token(browser)

        async def look() -> tuple[str, dict]:
            read = (await api.get(f"{API}{path}/review")).json()
            page = (await browser.get(f"/ui/{TENANT}{path}")).text
            shown = re.search(r'name="reviewed_access" value="(\w+)"', page).group(1)
            assert shown == read["access_sha256"]
            seen = {"definition_sha256": await hash_of(h, version), "reviewed_published": "1"}
            return page, seen | {"reviewed_access": shown}

        async def publish(seen: dict):
            if surface == "console":
                url = f"/ui/{TENANT}{path}/publish"
                return await post(browser, url, csrf, widening="yes", **seen)
            return await api.post(
                f"{API}{path}/publish", json={**seen, "acknowledge_widening": True}
            )

        before, seen = await look()
        if surface == "api without the digest":
            del seen["reviewed_access"]
        await h.plane.set_channel_agent(TENANT, ROOT, "C0ROUTED", "it-helper")
        refused = await publish(seen)
        assert refused.status_code == 409
        assert (await h.agents.get_version(TENANT, "it-helper", version)).status == "pending"

        after, seen = await look()
        assert "C0ROUTED" not in before and "C0ROUTED" in after
        assert (await publish(seen)).status_code in (200, 303)
    assert (await h.agents.get_version(TENANT, "it-helper", version)).status == "published"


async def test_the_page_shows_one_reach_when_a_channel_is_routed_while_it_is_read():
    """Fails if "Where it answers" is read apart from the reach the publish form names, so a
    channel routed in between is shown as if the form had counted it, or the other way round."""
    raw = agents_dict() | {"admins": [ROOT]}
    h = ConsoleHarness(tenant_store=InMemoryTenantStore(parse_agents_config(raw)))
    await h.seed_members()
    await publish_first(h)
    version = await second_version(h, lambda d: d.update(max_steps=3))
    path = f"/ui/{TENANT}/agents/it-helper/versions/{version}"
    # Notion is read between the two: that is when the channel is routed here.
    read_notion = h.notion.retrieve_database

    async def route_then_read(database_id):
        await h.plane.set_channel_agent(TENANT, ROOT, "C0ROUTED", "it-helper")
        return await read_notion(database_id)

    h.notion.retrieve_database = route_then_read
    c = await h.signed_in(ROOT)
    async with using(c):
        during = (await c.get(path)).text
        after = (await c.get(path)).text

    assert "C0ROUTED" not in part_in(during, "audience")
    assert "C0ROUTED" in part_in(after, "audience")


def drive_folders(*folders):
    return {"drive": {"folders": [{"id": i, "name": name} for i, name in folders]}}


def notion_pages(*pages):
    return {"notion": {"pages": [{"id": i, "name": name} for i, name in pages]}}


FOLDER = "Google Drive folder and all in it"
PAGES = "Notion page and all under it"
FILE = "Google Drive file"
SECTION = "section of a Google Doc"
MARKER = "style that marks the heading of section"


def section_block(doc_id, name):
    return {"id": doc_id, "doc_id": doc_id, "name": name, "heading": "Setup", "marker": "HEADING_2"}


@pytest.mark.parametrize(
    ("before", "after", "changes", "in_view"),
    [
        (
            drive_folders(("folder-0001", "Team folder")),
            drive_folders(("folder-0002", " team  Folder")),
            [
                (
                    "added",
                    f"{FOLDER} ' team Folder', a different folder with the same name (ID folder-0002)",
                ),
                (
                    "removed",
                    f"{FOLDER} 'Team folder', a different folder with the same name (ID folder-0001)",
                ),
            ],
            ["folder-0002"],
        ),
        (
            notion_pages(("a1", "Handbook")),
            notion_pages(("a1", "Handbook"), ("b2", "Handbook")),
            [("added", f"{PAGES} 'Handbook', a different page with the same name (ID b2)")],
            ["a1", "b2"],
        ),
        (
            drive_folders(("folder-0001", "Team folder")),
            drive_folders(("folder-0002", "Other folder")),
            [
                ("added", f"{FOLDER} 'Other folder' (ID folder-0002)"),
                ("removed", f"{FOLDER} 'Team folder' (ID folder-0001)"),
            ],
            [],
        ),
        (
            drive_folders(("folder-0001", "Team folder")),
            drive_folders(("folder-0002", "Te\u0430m folder")),
            [
                ("added", f"{FOLDER} 'Te\u0430m folder' (ID folder-0002)"),
                ("removed", f"{FOLDER} 'Team folder' (ID folder-0001)"),
            ],
            [],
        ),
        (
            {"drive": {"files": [{"id": "file-000001", "name": "Guide"}]}},
            {"drive": {"sections": [section_block("doc-0000002", "Guide")]}},
            [
                (
                    "added",
                    f"{SECTION} 'Guide', a different item with the same name (ID doc-0000002)",
                ),
                (
                    "removed",
                    f"{FILE} 'Guide', a different item with the same name (ID file-000001)",
                ),
                ("added", f"{MARKER} 'Guide' (ID doc-0000002): HEADING_2"),
            ],
            ["doc-0000002"],
        ),
        (
            {"drive": {"files": [{"id": "doc-0000001", "name": "Guide"}]}},
            {"drive": {"sections": [section_block("doc-0000001", "Guide")]}},
            [
                (
                    "added",
                    f"{SECTION} 'Guide', the same item, given in another way (ID doc-0000001)",
                ),
                (
                    "removed",
                    f"{FILE} 'Guide', the same item, given in another way (ID doc-0000001)",
                ),
                ("added", f"{MARKER} 'Guide': HEADING_2"),
            ],
            [],
        ),
        (
            notion_pages(("a1", "Handbook")),
            notion_pages(("a1", "Handbook"), ("b2", "Rules")),
            [("added", f"{PAGES} 'Rules'")],
            [],
        ),
    ],
    ids=[
        "folder swapped for its namesake",
        "two pages of one name",
        "swapped",
        "look-alike name",
        "same name, another kind",
        "same item, another kind",
        "only added",
    ],
)
async def test_grants_that_read_the_same_are_told_apart_in_plain_sight(
    h, before, after, changes, in_view
):
    """Fails if an approver can't see, without opening anything, which item was swapped for
    which, however alike their names, or that two share a name, or if IDs are shown on a
    version that only adds names that differ."""
    await make_published(h.agents, definition=helper_block() | {"grants": before, "actions": []})
    draft = await h.agents.create_draft(TENANT, "it-helper", OWNER)
    await h.agents.replace_draft(
        TENANT, "it-helper", draft.version, draft.definition | {"grants": after}
    )
    await h.agents.submit(TENANT, "it-helper", draft.version, OWNER)
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"/ui/{TENANT}/agents/it-helper/versions/2")).text

    assert [(kind, said) for kind, said, _ in changes_in(page)] == changes
    shown = re.findall(r"The ID of this one is ([\w-]+)", part_in(page, "access"))
    assert shown == in_view


@pytest.mark.parametrize(
    ("folders", "line"),
    [
        ([{"id": TEMPLATE_FOLDER, "name": "Offers"}], "New Docs go in “Offers”"),
        (
            [{"id": TEMPLATE_FOLDER, "name": "Offers"}, {"id": DRIVE_FOLDER, "name": "offers"}],
            f"New Docs go in “Offers” (ID {TEMPLATE_FOLDER} )",
        ),
        ([], f"New Docs go in the folder with the ID {TEMPLATE_FOLDER}"),
    ],
    ids=["a granted folder", "one of two of that name", "a folder it was not granted"],
)
async def test_an_approver_sees_where_a_template_puts_new_docs(h, folders, line):
    """Fails if the folder a template writes to is missing from the page or folded away."""
    grants = {"drive": {"folders": folders, "templates": [template_grant_block()]}}
    block = helper_block() | {"grants": grants, "actions": []}
    await h.agents.create_agent(TENANT, "it-helper", block, OWNER)
    await h.agents.submit(TENANT, "it-helper", 1, OWNER)
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(VERSION)).text
    assert line in part_in(page, "access")


async def test_a_first_publish_needs_the_acknowledgement(h):
    """Fails if a version with nothing published before it, which adds every grant and the whole
    audience, publishes without the acknowledgement, or its page does not list them as added."""
    await pending(h)
    sha = await hash_of(h, 1)
    with pytest.raises(WideningNotAcknowledged, match="IT requests"):
        await h.plane.publish_version(
            TENANT, ROOT, "it-helper", 1, reviewed_sha256=sha, reviewed_published="none"
        )
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(VERSION)).text
    assert 'name="widening"' in page
    assert ("added", "Notion list 'IT requests'", True) in changes_in(page)
    await h.plane.publish_version(
        TENANT, ROOT, "it-helper", 1, reviewed_sha256=sha, acknowledge_widening=True
    )
    assert (await h.agents.get_version(TENANT, "it-helper", 1)).status == "published"


async def test_a_widening_publish_needs_the_acknowledgement(h):
    """Fails if a version that adds a grant publishes without the approver's
    acknowledgement (plane, API or console), is refused with it, or leaves no audit event."""
    await publish_first(h)
    h.notion.add_free_page(PAGE, "Handbook")
    version = await second_version(h, add_page_grant)
    sha = await hash_of(h, version)
    bound = {"definition_sha256": sha, "reviewed_published": "1"}

    with pytest.raises(WideningNotAcknowledged, match="Handbook"):
        await h.plane.publish_version(TENANT, ROOT, "it-helper", version, reviewed_sha256=sha)
    async with api_client(h, ROOT) as api:
        url = f"{API}/agents/it-helper/versions/{version}/publish"
        refused = await api.post(url, json=bound)
        assert refused.status_code == 409 and "widens access" in refused.json()["error"]
    c = await h.signed_in(ROOT)
    async with using(c):
        path = f"/ui/{TENANT}/agents/it-helper/versions/{version}"
        page = (await c.get(path)).text
        assert 'name="widening"' in page
        assert 'name="reviewed_published" value="1"' in page
        csrf = await csrf_token(c)
        assert (await post(c, f"{path}/publish", csrf, **bound)).status_code == 409
        bound["reviewed_access"] = await access_shown(h.plane, version)
        allowed = await post(c, f"{path}/publish", csrf, widening="yes", **bound)
        assert allowed.status_code == 303
    assert (await h.agents.get_version(TENANT, "it-helper", version)).status == "published"
    assert "widening_confirm" in [e.kind for e in h.audit.events]


async def test_the_acknowledgement_names_the_version_it_was_reviewed_against(h):
    """Fails if an acknowledgement given against one published version is accepted after another
    version was published, when the diff the approver saw no longer describes the change."""
    await publish_first(h)
    h.notion.add_free_page(PAGE, "Handbook")
    second = await second_version(h, add_page_grant)
    third = await second_version(h, lambda d: d.update(max_steps=3))
    await h.plane.publish_version(
        TENANT,
        ROOT,
        "it-helper",
        second,
        reviewed_sha256=await hash_of(h, second),
        acknowledge_widening=True,
        reviewed_published="1",
    )

    async with api_client(h, ROOT) as api:
        stale = await api.post(
            f"{API}/agents/it-helper/versions/{third}/publish",
            json={
                "definition_sha256": await hash_of(h, third),
                "acknowledge_widening": True,
                "reviewed_published": "1",
            },
        )
    assert stale.status_code == 409 and "changed since you opened it" in stale.text
    assert (await h.agents.get_version(TENANT, "it-helper", third)).status == "pending"


async def test_a_narrowing_version_shows_no_banner_and_publishes_freely(h):
    """Fails if removing a grant raises the widening banner or demands the acknowledgement."""
    await publish_first(h)
    version = await second_version(h, lambda d: d["grants"]["notion"].update(databases=[]))
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"/ui/{TENANT}/agents/it-helper/versions/{version}")).text
    assert 'name="widening"' not in page
    assert changes_in(page) == [("removed", "Notion list 'IT requests'", False)]
    await h.plane.publish_version(
        TENANT, ROOT, "it-helper", version, reviewed_sha256=await hash_of(h, version)
    )


@pytest.mark.parametrize(
    ("audience", "warns"),
    [
        ({"channels": ["C0REQUESTS"]}, True),
        ({"channels": ["C0REQUESTS"], "dm": "everyone"}, False),
    ],
    ids=["omits dm", "dm everyone"],
)
async def test_a_draft_closing_direct_messages_warns_plainly(h, audience, warns):
    """Fails if a draft whose audience omits dm does not say plainly that direct messages
    will be closed, on the version page and in the diff the publish confirmation shows,
    or a draft keeping dm open warns."""
    await publish_first(h)
    version = await second_version(h, lambda d: d.update(audience=audience))
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"/ui/{TENANT}/agents/it-helper/versions/{version}")).text
    warning = "Nobody can use it by direct message."
    assert (warning in page) is warns
    line = "Nobody can use it by direct message"
    assert (("changed", line, False) in changes_in(page)) is warns


# --- check-grants detail -------------------------------------------------------------


async def test_a_creator_gets_ok_or_a_category_and_an_admin_gets_the_detail(h):
    """Fails if a creator calling check-grants learns property names, types or titles, or if
    the admin loses that detail."""
    h.notion.set_database_info(DB_ID, "HR salaries")
    schema = h.notion.schemas[DB_ID.replace("-", "")]
    schema["Agent request ID"]["type"] = "people"
    await pending(h)
    url = f"{API}/agents/it-helper/versions/1/check-grants"
    async with api_client(h, OWNER) as api:
        creator = (await api.post(url)).json()
    async with api_client(h, ROOT) as api:
        admin = (await api.post(url)).json()
    [seen] = creator["grants"]
    assert creator["ok"] is False and seen["ok"] is False and seen["reason"] == "mapping_mismatch"
    text = json.dumps(creator)
    assert "Agent request ID" not in text and "people" not in text and "HR salaries" not in text
    assert "request_id" in admin["grants"][0]["problems"][0]
    assert admin["grants"][0]["live_title"] == "HR salaries"


async def test_a_creator_is_told_why_a_page_is_unreachable_and_nothing_more(h):
    """Fails if a creator is given Notion's error type, rather than a category, for a page the
    integration cannot see."""
    definition = helper_block()
    add_page_grant(definition)
    await pending(h, definition)  # PAGE is not in Notion
    async with api_client(h, OWNER) as api:
        body = (await api.post(f"{API}/agents/it-helper/versions/1/check-grants")).json()
    page = next(g for g in body["grants"] if g["kind"] == "page")
    assert page["reason"] == "not_shared_with_integration" and "problems" not in page
    assert "FakeNotFound" not in json.dumps(body)


# --- the picker ----------------------------------------------------------------------


def notion_transport(seen: dict):
    """Notion's OAuth token and search endpoints: the token buys a listing of the creator's."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/oauth/token":
            seen["code"] = json.loads(request.content)["code"]
            return httpx.Response(200, json={"access_token": USER_TOKEN})
        if request.url.path == "/v1/search":
            seen["auth"] = request.headers["authorization"]
            if request.headers["authorization"] != f"Bearer {USER_TOKEN}":
                return httpx.Response(200, json={"results": [{"object": "page", "id": "x"}]})
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "object": "database",
                            "id": DB_ID,
                            "title": [{"plain_text": "IT requests"}],
                        },
                        {
                            "object": "page",
                            "id": PAGE,
                            "properties": {
                                "title": {"type": "title", "title": [{"plain_text": "Handbook"}]}
                            },
                        },
                    ],
                    "has_more": False,
                },
            )
        return httpx.Response(404)

    return httpx.MockTransport(handler)


def make_picker(seen: dict) -> Picker:
    config = PickerConfig("notion-client", "notion-secret")
    return Picker(config, HttpNotionOAuth(config, notion_transport(seen)))


@pytest.fixture
async def hp():
    seen: dict = {}
    harness = ConsoleHarness(picker=make_picker(seen), require_grant_picker=True)
    await harness.seed_members()
    harness.seen = seen
    return harness


async def start_flow(c) -> str:
    response = await post(c, f"{VERSION}/pick/start", await csrf_token(c))
    location = forwarded_to(response)
    assert location.startswith("https://api.notion.com/v1/oauth/authorize")
    return parse_qs(urlsplit(location).query)["state"][0]


async def test_a_notion_sign_in_with_the_wrong_state_is_refused(hp):
    """Fails if the Notion callback accepts a state this session never began, or one that
    another signed-in user began."""
    await hp.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    owner = await hp.signed_in(OWNER)
    other = await hp.signed_in(OTHER)
    async with using(owner), using(other):
        state = await start_flow(owner)
        forged = await owner.get("/auth/notion/callback", params={"code": "c", "state": "nope"})
        stolen = await other.get("/auth/notion/callback", params={"code": "c", "state": state})
        assert forged.status_code == 400 and stolen.status_code == 400
        assert "code" not in hp.seen  # Notion was never asked
        # The state was spent by the failed use: even the owner cannot reuse it.
        spent = await owner.get("/auth/notion/callback", params={"code": "c", "state": state})
        assert spent.status_code == 400


async def test_the_picker_lists_what_the_creators_token_sees_and_stores_no_token(hp):
    """Fails if the list comes from the tenant integration instead of the creator's token, if
    an object not in that list can be picked, or if the creator's token is kept anywhere."""
    definition = helper_block()
    add_page_grant(definition)
    await hp.plane.add_agent(TENANT, OWNER, "it-helper", definition)
    c = await hp.signed_in(OWNER)
    async with using(c):
        state = await start_flow(c)
        back = await c.get("/auth/notion/callback", params={"code": "abc", "state": state})
        assert back.status_code == 303 and back.headers["location"].endswith("/pick")
        assert hp.seen["auth"] == f"Bearer {USER_TOKEN}" and hp.seen["code"] == "abc"
        listing = (await c.get(back.headers["location"])).text
        assert "IT requests" in listing and "Handbook" in listing
        # Position 5 is not in the list; only positions 0 and 1 exist.
        chosen = await post(
            c,
            f"{VERSION}/pick/choose",
            await csrf_token(c),
            pick_0="yes",
            pick_1="yes",
            pick_5="yes",
        )
        assert chosen.status_code == 303
    picks = await hp.plane.version_review(TENANT, OWNER, "it-helper", 1)
    assert sorted(p.picked_by for p in picks.picks.values()) == [OWNER, OWNER]
    # Settle point: the flow is over. The token is in no store, session or audit row.
    holders = [hp.picker_state(), hp.plane._picks._rows, hp.audit.events, hp.sessions._rows]
    assert USER_TOKEN not in repr(holders)


async def test_a_grant_not_picked_cannot_be_submitted_when_the_picker_is_required(hp):
    """Fails if a creator can submit a new grant they did not choose from their Notion, or
    cannot once they have."""
    await hp.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    with pytest.raises(GrantNotPicked, match="IT requests"):
        await hp.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    from agentos.grant_picks import PickedObject

    await hp.plane.record_grant_picks(
        TENANT, OWNER, "it-helper", 1, [PickedObject(DB_ID.upper(), "database")]
    )
    await hp.plane.submit_version(TENANT, OWNER, "it-helper", 1)


@pytest.mark.parametrize(
    ("status", "cell"),
    [
        (VERIFIED, "yes, verified 2026-11-14 12:00 UTC"),
        (LOST, "can no longer see it in Notion (access lost)"),
        (CANNOT_VERIFY, "cannot verify (no consent)"),
        (None, "<dd>not checked yet</dd>"),
    ],
    ids=["verified", "lost", "cannot-verify", "not-checked"],
)
async def test_the_version_page_shows_the_creators_access_per_grant(status, cell):
    """Fails if the version page hides the nightly verdict on a grant, or shows the wrong one."""
    access = InMemoryCreatorAccessStore()
    harness = ConsoleHarness(picker=make_picker({}), creator_access=access)
    await harness.seed_members()
    await pending(harness)
    if status is not None:
        await access.record(
            TENANT,
            "it-helper",
            [AccessResult(normalize_id(DB_ID), status)],
            harness.clock(),
            {normalize_id(DB_ID)},
        )
    c = await harness.signed_in(ROOT)
    async with using(c):
        page = (await c.get(VERSION)).text
    assert cell in page
