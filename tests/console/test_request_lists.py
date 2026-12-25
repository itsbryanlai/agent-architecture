"""Choosing Notion content for an agent, and request lists: used as they are, completed or made.

Fakes only: the in-memory plane and console, FakeNotionAPI and a mocked Notion sign-in.
"""

import asyncio
import html
import re

import httpx
import pytest

from agentos.agent_store import WaitingForApproval
from agentos.connectors.notion import check_grant, normalize_id
from agentos.control import Forbidden
from agentos.grant_checker import GrantCheckUnavailable
from agentos.grant_picks import GrantNotPicked, PickedObject
from agentos.notion_picker import HttpNotionOAuth, Picker, PickerConfig
from agentos.request_lists import RequestListRefused, read_columns
from agentos.setup_tools import SetupTools
from tests.conftest import TENANT
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import (
    ADMIN2,
    OTHER,
    OWNER,
    ConsoleHarness,
    csrf_token,
    post,
    using,
)

AGENT = ("it-helper", 1)
VERSION = f"/ui/{TENANT}/agents/it-helper/versions/1"
LIST = "aaaaaaaa-0000-0000-0000-000000000001"
PAGE = "cccccccc-0000-0000-0000-000000000001"


def column(kind: str, *options: str, complete: tuple[str, ...] = ()) -> dict:
    return {"type": kind, "options": list(options), "complete": list(complete)}


def schema(**columns: dict) -> dict:
    """A list's columns by name (``_`` for a space), each with an ID that is not its name."""
    named = {name.replace("_", " "): c for name, c in columns.items()}
    return {name: {**c, "id": f"id{i}"} for i, (name, c) in enumerate(named.items())}


STATUS = column("status", "Open", "Closed", "Dropped", complete=("Closed", "Dropped"))
PEOPLE, TEXT, TITLE = column("people"), column("rich_text"), column("title")


def sign_in_listing() -> Picker:
    """A Notion sign-in whose listing is one page and one list."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/oauth/token":
            return httpx.Response(200, json={"access_token": "made-up-user-token"})
        title = {"title": {"type": "title", "title": [{"plain_text": "Handbook"}]}}
        results = [
            {"object": "page", "id": PAGE, "properties": title},
            {"object": "database", "id": LIST, "title": [{"plain_text": "Requests"}]},
        ]
        return httpx.Response(200, json={"results": results, "has_more": False})

    config = PickerConfig("made-up-client", "made-up-secret")
    return Picker(config, HttpNotionOAuth(config, httpx.MockTransport(handler)))


@pytest.fixture
async def h():
    """A draft with nothing granted, a Notion page, and a list with no useful columns yet."""
    harness = ConsoleHarness(picker=sign_in_listing())
    await harness.seed_members()
    block = helper_block()
    block["grants"]["notion"] = {"databases": [], "pages": []}
    await harness.plane.add_agent(TENANT, OWNER, "it-helper", block)
    harness.notion.add_free_page(PAGE, "Handbook")
    harness.notion.add_database(LIST)
    harness.notion.set_database_info(LIST, "Requests")
    harness.notion.set_schema(LIST, schema(Task=TITLE, Notes=TEXT))
    return harness


def tools(h, user: str = OWNER) -> SetupTools:
    return SetupTools(h.plane, TENANT, user)


async def draft(h):
    return await h.agents.get_version(TENANT, *AGENT)


async def grants(h):
    return (await draft(h)).agent().grants


def lists_under(h, page: str) -> list[str]:
    """The databases a person sees under the page in Notion."""
    blocks = h.notion.children.get(normalize_id(page), [])
    return [b["id"] for b in blocks if b["type"] == "child_database"]


# --- what each column is for ----------------------------------------------------------


@pytest.mark.parametrize(
    ("columns", "answers", "found", "finished", "missing", "asked"),
    [
        (
            {"Task": TITLE, "State": STATUS, "Requester": PEOPLE, "Agent_request_ID": TEXT},
            {},
            {
                "title": "Task",
                "status": "State",
                "requested_by": "Requester",
                "request_id": "Agent request ID",
            },
            ("Closed", "Dropped"),
            (),
            [],
        ),
        (
            {
                "Task": TITLE,
                "Status": STATUS,
                "Ana": PEOPLE,
                "Bo": PEOPLE,
                "Agent_request_ID": TEXT,
            },
            {},
            {"title": "Task", "status": "Status", "request_id": "Agent request ID"},
            ("Closed", "Dropped"),
            (),
            ["requested_by", "assignee"],
        ),
        (
            {
                "Task": TITLE,
                "Status": STATUS,
                "Ana": PEOPLE,
                "Bo": PEOPLE,
                "Agent_request_ID": TEXT,
            },
            {"requested_by": "Bo", "assignee": "Ana"},
            {
                "title": "Task",
                "status": "Status",
                "requested_by": "Bo",
                "assignee": "Ana",
                "request_id": "Agent request ID",
            },
            ("Closed", "Dropped"),
            (),
            [],
        ),
        (
            {
                "Task": TITLE,
                "Priority": column("select", "High"),
                "Status": column("select", "New", "Fixed"),
                "Requested_by": PEOPLE,
                "Assignee": PEOPLE,
                "Agent_request_ID": TEXT,
            },
            {},
            {
                "title": "Task",
                "status": "Status",
                "requested_by": "Requested by",
                "assignee": "Assignee",
                "request_id": "Agent request ID",
            },
            (),
            (),
            ["finished"],
        ),
        (
            {
                "Task": TITLE,
                "Status": column("status", "New", "Fixed"),
                "Requester": PEOPLE,
                "Agent_request_ID": TEXT,
            },
            {"finished": ["Fixed"]},
            {
                "title": "Task",
                "status": "Status",
                "requested_by": "Requester",
                "request_id": "Agent request ID",
            },
            ("Fixed",),
            (),
            [],
        ),
        (
            {"Task": TITLE, "Priority": column("select", "High"), "Requester": PEOPLE},
            {},
            {"title": "Task", "requested_by": "Requester"},
            (),
            ("Agent request ID",),
            ["status"],
        ),
        (
            {"Task": TITLE, "Status": TEXT, "Assignee": PEOPLE, "Notes": TEXT},
            {},
            {"title": "Task", "assignee": "Assignee"},
            (),
            ("Status 2", "Requested by", "Agent request ID"),
            [],
        ),
        (
            {"Task": TITLE, "STATUS": TEXT, "Requester": PEOPLE, "Agent_request_ID": TEXT},
            {},
            {"title": "Task", "requested_by": "Requester", "request_id": "Agent request ID"},
            (),
            ("Status 2",),
            [],
        ),
        (
            {
                "Task": TITLE,
                "Approval": STATUS,
                "Status": column("select", "New", "Fixed"),
                "Requester": PEOPLE,
                "Agent_request_ID": TEXT,
            },
            {},
            {
                "title": "Task",
                "status": "Status",
                "requested_by": "Requester",
                "request_id": "Agent request ID",
            },
            (),
            (),
            ["finished"],
        ),
        (
            {"Task": TITLE, "Approval": STATUS, "Approver": PEOPLE, "Agent_request_ID": TEXT},
            {},
            {"title": "Task", "request_id": "Agent request ID"},
            (),
            (),
            ["status", "requested_by", "assignee"],
        ),
        (
            {"Task": TITLE, "Status": STATUS, "Owner": PEOPLE, "Reviewer": PEOPLE},
            {},
            {"title": "Task", "status": "Status", "assignee": "Owner"},
            ("Closed", "Dropped"),
            ("Agent request ID",),
            ["requested_by"],
        ),
        (
            {"Task": TITLE, "Status": STATUS, "Ana": PEOPLE, "Agent_request_ID": TEXT},
            {"requested_by": "Ana", "assignee": "Ana"},
            {
                "title": "Task",
                "status": "Status",
                "requested_by": "Ana",
                "request_id": "Agent request ID",
            },
            ("Closed", "Dropped"),
            (),
            [],
        ),
    ],
    ids=[
        "clean",
        "two people columns",
        "two people columns answered",
        "select status",
        "no groups",
        "only a priority, no request ID",
        "a name taken by another type",
        "a name taken in other letters",
        "a select named status beside another status",
        "only columns with other names",
        "an owner and a reviewer",
        "one column for both",
    ],
)
def test_a_lists_columns_are_mapped_asked_about_or_missing(
    columns, answers, found, finished, missing, asked
):
    """Fails if a column whose name does not say what it is for is used without asking, or a
    column to add takes a name the list already uses."""
    plan = read_columns(LIST, "Requests", schema(**columns), answers)

    assert (plan.columns, plan.finished, plan.missing) == (found, finished, missing)
    assert [q.role for q in plan.questions] == asked


# --- adding the missing columns -------------------------------------------------------


async def test_columns_are_added_only_after_a_yes_that_names_them(h):
    """Fails if a list is changed without the person's yes to every column it lacks."""
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])
    before = await h.notion.retrieve_schema(LIST)

    with pytest.raises(RequestListRefused, match="Requested by"):
        await tools(h).add_missing_columns(*AGENT, LIST, ["Status"])

    assert await h.notion.retrieve_schema(LIST) == before


async def test_a_column_someone_else_added_meanwhile_is_left_as_it_is(h):
    """Fails if a yes given before someone added a column of that name changes their column."""
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])
    plan = await tools(h).use_request_list(*AGENT, LIST)
    theirs = schema(Task=TITLE, Status=TEXT)
    h.notion.set_schema(LIST, theirs)

    with pytest.raises(RequestListRefused, match="Status 2"):
        await tools(h).add_missing_columns(*AGENT, LIST, list(plan.missing))

    assert await h.notion.retrieve_schema(LIST) == theirs


async def test_two_overlapping_yeses_add_the_columns_once(h):
    """Fails if a second request adds columns while the first is still on its way."""
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])
    names = list((await tools(h).use_request_list(*AGENT, LIST)).missing)
    hang = h.notion.hang_before_write("columns")
    first = asyncio.create_task(tools(h).add_missing_columns(*AGENT, LIST, names))
    await hang.reached.wait()

    with pytest.raises(RequestListRefused, match="being added"):
        await tools(h).add_missing_columns(*AGENT, LIST, names)
    hang.release()
    await first

    assert [name for name, _ in h.notion.calls].count("add_properties") == 1


@pytest.mark.parametrize(
    ("columns", "answers"),
    [
        ({"Status": STATUS, "Stage": STATUS, "Requester": PEOPLE}, {"status": ""}),
        (
            {"Status": STATUS, "Requester": PEOPLE, "Submitted_by": PEOPLE},
            {"requested_by": "", "assignee": ""},
        ),
    ],
    ids=["status", "who asked"],
)
async def test_none_of_these_adds_one_column_and_the_list_is_used_with_it(h, columns, answers):
    """Fails if "None of these" is answered by yet another new column after one was added."""
    h.notion.set_schema(LIST, schema(Task=TITLE, Agent_request_ID=TEXT, **columns))
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])
    [new] = (await tools(h).use_request_list(*AGENT, LIST, answers)).missing

    await tools(h).add_missing_columns(*AGENT, LIST, [new], answers)
    settled = await tools(h).add_missing_columns(*AGENT, LIST, [new], answers)

    plan = await tools(h).use_request_list(*AGENT, LIST, settled)
    assert (plan.in_use, plan.columns[next(iter(answers))]) == (True, new)
    assert len(await h.notion.retrieve_schema(LIST)) == len(columns) + 3


async def test_nothing_is_recorded_when_no_column_was_missing(h):
    """Fails if the audit log says columns were added to a list that had them all."""
    full = schema(Task=TITLE, Status=STATUS, Requester=PEOPLE, Agent_request_ID=TEXT)
    h.notion.set_schema(LIST, full)
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])

    await tools(h).add_missing_columns(*AGENT, LIST, ["Status"])
    await tools(h).use_request_list(*AGENT, LIST)

    assert [e.kind for e in h.audit.events][-2:] == ["grant_pick", "agent_edit"]


@pytest.mark.parametrize("lost", [False, True], ids=["answered", "answer lost"])
async def test_adding_columns_twice_adds_them_once_and_leaves_the_others(h, lost):
    """Fails if a repeat or a lost answer adds a column again or reports a failure, or if a
    column that was there changes."""
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])
    before = await h.notion.retrieve_schema(LIST)
    plan = await tools(h).use_request_list(*AGENT, LIST)
    if lost:
        h.notion.fail_after_write("columns")

    await tools(h).add_missing_columns(*AGENT, LIST, list(plan.missing))
    once = await h.notion.retrieve_schema(LIST)
    await tools(h).add_missing_columns(*AGENT, LIST, list(plan.missing))

    assert await h.notion.retrieve_schema(LIST) == once
    assert set(once) == {"Task", "Notes", "Status", "Requested by", "Agent request ID"}
    assert {name: once[name] for name in before} == before
    assert (await tools(h).use_request_list(*AGENT, LIST)).in_use
    events = [e for e in h.audit.events if e.tool == "add_list_columns"]
    assert [e.target for e in events] == [normalize_id(LIST)]


# --- making a list --------------------------------------------------------------------


async def chosen_parent(h) -> None:
    await tools(h).choose_parent_page(*AGENT, PickedObject(PAGE, "page", "Handbook"))


async def test_a_new_list_is_found_again_when_its_answer_is_lost(h):
    """Fails if a lost answer makes a second list, leaves the first out of the draft, or takes
    a list of the same title that another agent or a person made."""
    await h.plane.add_agent(TENANT, OWNER, "other", helper_block())
    await tools(h).choose_parent_page("other", 1, PickedObject(PAGE, "page", "Handbook"))
    await tools(h).create_request_list("other", 1, PAGE, "IT requests")
    await h.notion.create_database(PAGE, "IT requests", "my own", {"Name": {"title": {}}})
    theirs = lists_under(h, PAGE)
    await chosen_parent(h)
    h.notion.fail_after_write("database")
    h.notion.delay_visibility(1)

    plan = await tools(h).create_request_list(*AGENT, PAGE, "IT requests")
    again = await tools(h).create_request_list(*AGENT, PAGE, " it  Requests ")

    assert plan.in_use and again.in_use
    assert lists_under(h, PAGE) == [*theirs, plan.database]
    held = await grants(h)
    assert [(g.id, g.name, g.done_values) for g in held.notion_databases] == [
        (plan.database, "IT requests", ["Done"])
    ]
    assert held.notion_pages == []  # the page it sits under is not given to the agent
    assert (await check_grant(h.notion, held.notion_databases[0], require_ids=True)).problems == []


async def test_a_second_click_while_the_list_is_being_made_makes_no_second_list(h):
    """Fails if two overlapping requests each create a list."""
    await chosen_parent(h)
    hang = h.notion.hang_after_write("database")
    first = asyncio.create_task(tools(h).create_request_list(*AGENT, PAGE, "IT requests"))
    await hang.reached.wait()

    with pytest.raises(RequestListRefused, match="being created"):
        await tools(h).create_request_list(*AGENT, PAGE, "IT requests")
    hang.release()

    assert lists_under(h, PAGE) == [(await first).database]


async def test_a_slow_attempt_that_lost_its_turn_makes_no_second_list(h):
    """Fails if a request that waited past its lease still creates, after another one did."""
    await chosen_parent(h)
    h.notion.refuse_schema_writes(TimeoutError())
    with pytest.raises(GrantCheckUnavailable):
        await tools(h).create_request_list(*AGENT, PAGE, "IT requests")
    h.notion.refuse_schema_writes(None)
    hang = h.notion.hang_next_read("list_child_blocks")
    slow = asyncio.create_task(tools(h).create_request_list(*AGENT, PAGE, "IT requests"))
    await asyncio.wait_for(hang.reached.wait(), 5)  # it never looks: fail, do not hang
    h.clock.advance(minutes=2)
    h.notion.delay_visibility(20)
    made = await tools(h).create_request_list(*AGENT, PAGE, "IT requests")
    hang.release()

    with pytest.raises(RequestListRefused, match="being created"):
        await slow

    assert lists_under(h, PAGE) == [made.database]


@pytest.mark.parametrize("gone", ["in the trash", "deleted for good"])
async def test_a_list_that_was_deleted_says_to_use_another_title(h, gone):
    """Fails if asking again for a list that was deleted puts it in the draft, or leaves the
    person with no way on."""
    await chosen_parent(h)
    made = normalize_id((await tools(h).create_request_list(*AGENT, PAGE, "IT requests")).database)
    if gone == "in the trash":
        h.notion.database_info[made]["in_trash"] = True
    else:
        del h.notion.database_info[made], h.notion.schemas[made], h.notion.databases[made]
    await tools(h).remove_content(*AGENT, "notion", made)

    with pytest.raises(RequestListRefused, match="or use another title"):
        await tools(h).create_request_list(*AGENT, PAGE, "IT requests")

    assert (await grants(h)).notion_databases == []


@pytest.mark.parametrize("died", ["before the answer", "before the grant"])
async def test_a_retry_after_a_crash_finishes_with_the_list_already_made(h, monkeypatch, died):
    """Fails if a console that stops after Notion made the list leaves it unused, or a retry
    makes another."""
    await chosen_parent(h)
    if died == "before the answer":
        hang = h.notion.hang_after_write("database")
        task = asyncio.create_task(tools(h).create_request_list(*AGENT, PAGE, "IT requests"))
        await hang.reached.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        h.clock.advance(minutes=2)
    else:
        with monkeypatch.context() as m:

            async def stopped(*args, **kwargs):
                raise ConnectionError("the console stopped here")

            m.setattr(h.agents, "update_draft", stopped)
            with pytest.raises(ConnectionError):
                await tools(h).create_request_list(*AGENT, PAGE, "IT requests")
    [made] = lists_under(h, PAGE)
    assert (await grants(h)).notion_databases == []

    await tools(h).create_request_list(*AGENT, PAGE, "IT requests")

    assert lists_under(h, PAGE) == [made]
    assert [g.id for g in (await grants(h)).notion_databases] == [made]


@pytest.mark.parametrize(
    ("actor", "case", "refusal"),
    [
        (OWNER, "draft", None),
        (OWNER, "chosen again", None),
        (ADMIN2, "chosen again", None),
        (ADMIN2, "draft", GrantNotPicked),
        (OTHER, "draft", Forbidden),
        (OWNER, "submitted", WaitingForApproval),
        (OWNER, "an action for files", RequestListRefused),
    ],
    ids=[
        "who chose it",
        "who chose it first of two",
        "who chose it last of two",
        "an admin who did not choose it",
        "not an editor",
        "waiting for approval",
        "an action that is not for a list",
    ],
)
async def test_only_an_editor_who_chose_the_content_may_use_it(h, actor, case, refusal):
    """Fails if someone reads or changes a list, or makes one under a page, that they did not
    choose from their own Notion for a draft they may edit, or if one who did is refused
    because someone else chose it too. Fails too if a wrong action is refused only after the
    list was made."""
    content = [PickedObject(LIST, "database", "Requests")]
    await chosen_parent(h)
    await tools(h).choose_content(*AGENT, content)
    if case == "chosen again":
        await tools(h, ADMIN2).choose_content(*AGENT, content)
        await tools(h, ADMIN2).choose_parent_page(*AGENT, PickedObject(PAGE, "page", "Handbook"))
    if case == "submitted":
        await h.agents.submit(TENANT, *AGENT, OWNER)
    calls = [
        lambda t: t.read_request_list(*AGENT, LIST),
        lambda t: t.add_missing_columns(
            *AGENT, LIST, ["Status", "Requested by", "Agent request ID"]
        ),
        lambda t: t.use_request_list(*AGENT, LIST),
        lambda t: t.create_request_list(*AGENT, PAGE, "IT requests"),
    ]
    if case == "an action for files":
        wrong = {"actions": ["comment_on_file"]}
        calls = [
            lambda t: t.use_request_list(*AGENT, LIST, **wrong),
            lambda t: t.create_request_list(*AGENT, PAGE, "IT requests", **wrong),
        ]
    before = await h.notion.retrieve_schema(LIST)

    for call in calls:
        if refusal is None:
            await call(tools(h, actor))
        else:
            with pytest.raises(refusal):
                await call(tools(h, actor))

    changed = await h.notion.retrieve_schema(LIST) != before
    assert (changed, len(lists_under(h, PAGE))) == ((True, 1) if refusal is None else (False, 0))


async def test_a_list_set_up_one_way_is_not_changed_by_setting_it_up_another(h):
    """Fails if one person's answers about a list silently replace another's."""
    two = {"Task": TITLE, "Status": STATUS, "Ana": PEOPLE, "Bo": PEOPLE, "Agent_request_ID": TEXT}
    h.notion.set_schema(LIST, schema(**two))
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])
    await tools(h).use_request_list(*AGENT, LIST, {"requested_by": "Ana", "assignee": "Bo"})

    with pytest.raises(RequestListRefused, match="other columns"):
        await tools(h).use_request_list(*AGENT, LIST, {"requested_by": "Bo", "assignee": "Ana"})

    assert [g.requested_by_prop for g in (await grants(h)).notion_databases] == ["Ana"]


# --- the console ----------------------------------------------------------------------


async def at_the_listing(client) -> str:
    """Sign in to Notion and stop at the listing. Returns the session's form token."""
    token = await csrf_token(client)
    start = await post(client, f"{VERSION}/pick/start", token)
    state = re.search(r"state=([\w-]+)", start.text).group(1)
    await client.get("/auth/notion/callback", params={"code": "c", "state": state})
    return token


def visible(page: httpx.Response) -> str:
    """The page's words, without its tags."""
    body = re.split(r"<main[^>]*>", page.text)[1]
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", body)).split())


async def test_a_ticked_page_is_in_the_draft_and_can_be_taken_out_again(h):
    """Fails if a chosen page still has to be typed into the definition, or cannot be removed
    without forgetting who chose it."""
    client = await h.signed_in(OWNER)
    async with using(client):
        token = await at_the_listing(client)
        done = await post(client, f"{VERSION}/pick/choose", token, pick_0="yes")
        assert done.headers["location"] == f"{VERSION}?done=picked"
        assert [(g.id, g.name) for g in (await grants(h)).notion_pages] == [(PAGE, "Handbook")]

        await post(client, f"{VERSION}/notion/remove", token, grant_id=PAGE)

    assert (await grants(h)).notion_pages == []
    picks = (await h.plane.version_review(TENANT, OWNER, *AGENT)).picks
    assert picks[normalize_id(PAGE)].picked_by == OWNER


async def test_a_ticked_list_asks_what_it_must_and_then_shows_its_mapping_in_words(h):
    """Fails if a list with open questions is used without asking, its missing column is not
    offered by name, or the version page does not say in words how it is used."""
    choice = column("select", "New", "Fixed")
    h.notion.set_schema(LIST, schema(Task=TITLE, Stage=choice, Ana=PEOPLE, Bo=PEOPLE))
    client = await h.signed_in(OWNER)
    async with using(client):
        token = await at_the_listing(client)
        next_step = await post(client, f"{VERSION}/pick/choose", token, pick_1="yes")
        asked = visible(await client.get(next_step.headers["location"]))
        assert "Which column says who asked?" in asked
        assert "Which options of Stage mean a request is finished?" in asked
        assert LIST not in asked and "people" not in asked

        answers = {"role_requested_by": "none", "role_assignee": "=Ana", "finished": "Fixed"}
        sent = {"database": LIST, **answers}
        offer = await post(client, f"{VERSION}/pick/list", token, **sent)
        assert "this list doesn't have: Requested by, Agent request ID" in visible(offer)
        carried = dict(re.findall(r'type="hidden" name="(\w+)" value="([^"]*)"', offer.text))
        assert answers.items() <= carried.items()

        columns = re.findall(r'name="column" value="([^"]*)"', offer.text)
        await post(client, f"{VERSION}/pick/list", token, **sent, add="yes", column=columns)
        page = visible(await client.get(VERSION))

    assert "Stage: finished when Fixed Who asked: Requested by Who does the work: Ana" in page


@pytest.mark.parametrize(
    ("ticked", "says", "actions"),
    [
        (["create_item"], "The actions you ticked were added.", {"my_items", "create_item"}),
        ([], "Nothing changed.", {"my_items"}),
    ],
    ids=["another action", "nothing new"],
)
async def test_choosing_a_list_the_draft_has_adds_the_ticked_actions(h, ticked, says, actions):
    """Fails if the page says something was added that was not, or the ticked actions of a list
    already in the draft are dropped or lead to its questions again."""
    two = {"Task": TITLE, "Status": STATUS, "Ana": PEOPLE, "Bo": PEOPLE, "Agent_request_ID": TEXT}
    h.notion.set_schema(LIST, schema(**two))
    await tools(h).choose_content(*AGENT, [PickedObject(LIST, "database", "Requests")])
    answers = {"requested_by": "Ana", "assignee": "Bo"}
    await h.plane.set_draft_actions(
        TENANT, OWNER, *AGENT, ["my_items"], base_sha256=(await draft(h)).base_sha256
    )
    await tools(h).use_request_list(*AGENT, LIST, answers)
    held = await grants(h)
    client = await h.signed_in(OWNER)
    async with using(client):
        token = await at_the_listing(client)
        form = {"pick_1": "yes", "list_actions": "yes", "action": ticked}
        done = await post(client, f"{VERSION}/pick/choose", token, **form)
        assert says in visible(await client.get(done.headers["location"]))

    assert (await grants(h), (await draft(h)).agent().actions) == (held, actions)


async def test_a_list_made_from_the_console_is_in_the_draft(h):
    """Fails if "Create a request list for me" needs another page to work: the title kept after
    a refusal, the ticked actions added to those the draft has, and the list in the draft."""
    await h.plane.set_draft_actions(
        TENANT, OWNER, *AGENT, ["my_items"], base_sha256=(await draft(h)).base_sha256
    )
    client = await h.signed_in(OWNER)
    async with using(client):
        token = await at_the_listing(client)
        gone = h.notion.free_pages.pop(normalize_id(PAGE))
        form = {"page": "0", "title": "IT requests"}
        refused = await post(client, f"{VERSION}/pick/create", token, **form)
        assert refused.status_code == 409
        assert "This page isn't shared with the app." in visible(refused)
        assert 'value="IT requests"' in refused.text

        h.notion.free_pages[normalize_id(PAGE)] = gone
        offered = await client.get(f"{VERSION}/pick")
        ticked = re.findall(r'name="action" value="(\w+)" checked', offered.text)
        assert set(ticked) == {"create_item", "search_items"}
        assert "Create Notion items" in visible(offered)
        form |= {"list_actions": "yes", "action": ["create_item", "add_comment"]}
        made = await post(client, f"{VERSION}/pick/create", token, **form)
        assert made.headers["location"] == f"{VERSION}?done=list-created"
        page = visible(await client.get(VERSION))

    assert "IT requests list Status: finished when Done Who asked: Requested by" in page
    assert (await draft(h)).agent().actions == {"create_item", "add_comment", "my_items"}
