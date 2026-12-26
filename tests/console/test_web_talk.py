"""The console's pages for setting an agent up by conversation, over the real functions behind
them. Fakes only: a scripted model, FakeNotionAPI, FakeGoogleAccounts and a mocked sign-in."""

import html
import re
import secrets
from datetime import UTC, datetime
from decimal import Decimal
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from agentos import ids
from agentos.config import SETUP_ID, parse_agents_config
from agentos.connectors.google_iam import MIME_SHEET, DriveItem, FakeGoogleAccounts
from agentos.credentials import InMemoryCredentialStore, TenantCredentials
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.grant_picks import PickedObject
from agentos.knowledge.embedder import FakeEmbedder
from agentos.knowledge.store import PageSync
from agentos.models import LLMResponse
from agentos.notion_picker import HttpNotionOAuth, Picker, PickerConfig
from agentos.slack_client import FakeSlack
from agentos.tenant_store import InMemoryTenantStore
from tests.conftest import TENANT, two_tenant_dicts
from tests.helpers.agents import edit_now, helper_block, make_published
from tests.helpers.budgets import usage_row
from tests.helpers.console_harness import (
    ADMIN2,
    OTHER,
    OWNER,
    ROOT,
    ConsoleHarness,
    csrf_token,
    fake_slack_for,
    forwarded_to,
    post,
    request_id_in,
    using,
    words_in,
)
from tests.helpers.drive import drive_account_email
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.setup_chat import says, talk_harness, uses

NOTION_ENV = two_tenant_dicts()[0]["secrets"]["notion_token_env"]
UI = f"/ui/{TENANT}"
AGENT = f"{UI}/agents/it-helper"
TALK = f"{AGENT}/talk"
PAGE, LIST = "aa" * 16, "bb" * 16
FOLDER, SHEET = "drive-folder-0001", "drive-sheet-00001"
EVIL = "<img src=x onerror=alert(1)><a href='https://evil.example'>here</a>"


def notion_sign_in() -> Picker:
    """A Notion sign-in, for a person's own listing and for the organisation's connection."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/oauth/token":
            bought = {"access_token": "made-up", "workspace_id": "w1", "workspace_name": "Acme HQ"}
            return httpx.Response(200, json=bought | {"bot_id": "b1"})
        if request.url.path == "/v1/users/me":
            return httpx.Response(200, json={"object": "user", "id": "b1", "type": "bot"})
        title = {"title": {"type": "title", "title": [{"plain_text": "Handbook"}]}}
        page = {"object": "page", "id": PAGE, "properties": title}
        listed = {"object": "database", "id": LIST, "title": [{"plain_text": "Requests"}]}
        return httpx.Response(200, json={"results": [page, listed], "has_more": False})

    config = PickerConfig("made-up-client", "made-up-secret")
    return Picker(config, HttpNotionOAuth(config, httpx.MockTransport(handler)))


@pytest.fixture
async def t():
    keys = RefreshableKeyStore({(TENANT, 1): secrets.token_bytes(32)})
    await keys.refresh()
    google, slack = FakeGoogleAccounts(), FakeSlack()
    acme, globex = two_tenant_dicts()
    acme["admins"] = globex["admins"] = [ROOT]
    console = ConsoleHarness(
        tenant_store=InMemoryTenantStore(parse_agents_config(acme), parse_agents_config(globex)),
        picker=notion_sign_in(),
        credentials=TenantCredentials(InMemoryCredentialStore(), keys),
        drive=InMemoryDriveConnectionStore(),
        google=google,
        slack_for=fake_slack_for(slack),
    )
    console.notion.add_free_page(PAGE, "Handbook")
    await console.seed_members()
    harness = await talk_harness(keys, console)
    harness.google, harness.slack, harness.keys = google, slack, keys
    return harness


async def draft(t, member: str = OWNER, pages=()) -> None:
    """A draft that reads these pages and nothing else."""
    block = helper_block()
    block["grants"]["notion"] = {"databases": [], "pages": list(pages)}
    block["actions"] = []
    await t.console.plane.add_agent(TENANT, member, "it-helper", block)


async def said_and_answered(t, member: str, *replies) -> None:
    n = len(t.started)
    await t.chat.send(TENANT, member, f"message {n}", f"r{n}", "it-helper")
    await t.answer(*replies)


def log_in(page: str) -> str:
    """What the conversation shows, as a person reads it."""
    return words_in(re.search(r'<div id="log".*?(?=<div id="state")', page, re.DOTALL)[0])


# --- the conversation ----------------------------------------------------------------


async def begin(c, *texts):
    """Send these as the first message, one after the other, from one opened page."""
    new = await c.get(f"{UI}/agents/new")
    form = {"request_id": request_id_in(new.text, f"{UI}/agents/new")}
    token = await csrf_token(c)
    return [await post(c, f"{UI}/agents/new", token, text=text, **form) for text in texts]


async def test_opening_the_page_for_a_new_agent_makes_none(t):
    """Fails if a person who only looks at the page leaves an agent behind."""
    c = await t.console.signed_in(OWNER)
    async with using(c):
        assert (await c.get(f"{UI}/agents/new")).status_code == 200

    assert await t.console.agents.list_agents(TENANT) == []


async def test_a_first_message_posted_twice_makes_one_agent_with_one_message(t):
    """Fails if a double post makes two agents or messages."""
    c = await t.console.signed_in(OWNER)
    async with using(c):
        first, second = await begin(c, "an IT helper", "an IT helper")
        page = await c.get(first.headers["location"])

    assert first.headers["location"] == second.headers["location"]
    assert len(await t.console.agents.list_agents(TENANT)) == 1
    assert log_in(page.text) == "You: an IT helper"


async def test_the_answer_to_a_first_message_shows_without_the_script(t):
    """Fails if a plain reload does not show the answer."""
    c = await t.console.signed_in(OWNER)
    async with using(c):
        [sent] = await begin(c, "an IT helper")
        await t.answer(says("What should it know?"))
        page = await c.get(sent.headers["location"])

    assert log_in(page.text) == "You: an IT helper Setup assistant: What should it know?"


async def test_the_page_for_a_new_agent_leads_to_an_unfinished_conversation(t):
    """Fails if a person who left a setup half done has to look for it."""
    c = await t.console.signed_in(OWNER)
    async with using(c):
        [sent] = await begin(c, "an IT helper")
        await t.answer(says("What should it know?"))
        new = await c.get(f"{UI}/agents/new")

    assert sent.headers["location"].partition("#")[0] in new.text


async def test_a_first_message_changed_after_its_answer_was_lost_makes_no_second_agent(t):
    """Fails if other words sent from the same page begin another agent, or are lost."""
    c = await t.console.signed_in(OWNER)
    async with using(c):
        sent, changed = await begin(c, "an IT helper", "an IT helper for Oslo")

    assert len(await t.console.agents.list_agents(TENANT)) == 1
    assert log_in(changed.text) == "You: an IT helper"
    talk = sent.headers["location"].partition("#")[0]
    assert f'action="{talk}"' in changed.text
    assert re.search(r'<textarea id="say"[^>]*>an IT helper for Oslo</textarea>', changed.text)


async def test_try_again_answers_the_message_that_failed(t):
    """Fails if the person has to write again what was not answered."""
    await draft(t)
    await t.chat.send(TENANT, OWNER, "my message", "r1", "it-helper")
    await t.fail()
    c = await t.console.signed_in(OWNER)
    async with using(c):
        await submit(c, TALK, f"{TALK}/resend")
        await t.answer(says("Here it is."))
        shown = log_in((await c.get(TALK)).text)

    assert shown == "You: my message Setup assistant: Here it is."


async def test_start_again_clears_the_words_and_keeps_the_agent(t):
    """Fails if the old conversation stays, or its agent goes with it."""
    await draft(t)
    await said_and_answered(t, OWNER, uses("set_basics", name="Desk helper"), says("Noted."))
    c = await t.console.signed_in(OWNER)
    async with using(c):
        await submit(c, TALK, f"{TALK}/again")
        page = (await c.get(TALK)).text

    assert "message 0" not in page and "Noted." not in page
    record = await t.console.agents.get_version(TENANT, "it-helper", 1)
    assert record.definition["name"] == "Desk helper"


async def test_a_session_that_ended_says_so_and_signing_in_comes_back_here(t):
    """Fails if the script is sent on to Slack, or the sign-in ends on another page than the
    conversation, or on one of another site."""
    await draft(t)
    c = await t.console.signed_in(OWNER)
    async with using(c):
        c.cookies.clear()
        ended = await c.get(f"{TALK}/messages?after=0", headers={"X-Fragment": "yes"})
        way_back = html.unescape(re.search(r'<a href="(/login[^"]*)"', ended.text)[1])
        back = await t.console.sign_in_as(c, OWNER, begin=way_back)
        astray = await t.console.sign_in_as(c, OWNER, begin="/login?next=//evil.example/ui/x")

    assert ended.status_code == 401 and "set-cookie" not in ended.headers
    assert 'data-ended="yes"' in ended.text and "You were signed out" in ended.text
    assert back.headers["location"] == TALK
    assert astray.headers["location"] == f"{UI}/agents"


@pytest.mark.parametrize(
    ("member", "status", "seen"), [(OWNER, 200, True), (ADMIN2, 200, False), (OTHER, 404, False)]
)
async def test_a_conversation_is_shown_to_the_person_who_had_it(t, member, status, seen):
    """Fails if an admin reads what a creator wrote, or someone who may not change the agent
    gets its page or its messages."""
    await draft(t)
    await said_and_answered(t, OWNER, says("Noted."))
    c = await t.console.signed_in(member)
    async with using(c):
        shown = [await c.get(TALK), await c.get(f"{TALK}/messages?after=0")]

    assert [r.status_code for r in shown] == [status] * 2
    assert ["message 0" in r.text for r in shown] == [seen] * 2


@pytest.mark.parametrize("state", ["busy", "paused"])
@pytest.mark.parametrize("script", [False, True])
async def test_a_message_that_is_not_taken_keeps_the_words(t, state, script):
    """Fails if a message refused while an answer is written, or over the monthly limit, is
    lost, is shown as sent, or comes back without a reason."""
    await draft(t)
    if state == "paused":
        await said_and_answered(t, OWNER, says("Dear.", dollars=2))
        reason = "limit"
    else:
        await t.chat.send(TENANT, OWNER, "first", "r1", "it-helper")
        reason = "still"
    c = await t.console.signed_in(OWNER)
    async with using(c):
        token = await csrf_token(c)
        c.headers.update({"X-Fragment": "yes"} if script else {})
        refused = await post(c, TALK, token, text="my long message", request_id="b" * 32, after="0")

    assert refused.status_code == 409
    [error] = re.findall(r'<p class="error" role="alert">(.*?)</p>', refused.text)
    assert reason in error
    if script:  # the script leaves the box alone when the answer is marked as a refusal
        assert 'data-refused="yes"' in refused.text and "my long message" not in refused.text
    else:
        assert re.search(r'<textarea id="say"[^>]*>my long message</textarea>', refused.text)


async def test_only_what_came_after_a_message_is_sent(t):
    """Fails if a poll sends the whole conversation again, or the panel does not come with it."""
    await draft(t)
    await said_and_answered(t, OWNER, says("Old answer."))
    last = (await t.chat.read(TENANT, OWNER, "it-helper")).last_seq
    await said_and_answered(t, OWNER, uses("set_basics", name="Desk helper"), says("New answer."))
    c = await t.console.signed_in(OWNER)
    async with using(c):
        news = await c.get(f"{TALK}/messages", params={"after": last})

    assert "New answer." in news.text and "Old answer." not in news.text
    panel = re.search(r'data-part="about">.*', news.text, re.DOTALL)[0]
    assert "Desk helper" in panel
    assert 'data-working="no"' in news.text


async def test_the_page_says_that_someone_else_changed_the_agent(t):
    """Fails if a person goes on as if the draft were as they left it."""
    await draft(t)
    await said_and_answered(t, OWNER, says("Noted."))
    c = await t.console.signed_in(OWNER)
    async with using(c):
        before = (await c.get(TALK)).text
        block = helper_block() | {"name": "Renamed", "actions": []}
        await edit_now(t.console.plane, ADMIN2, 1, block)
        after = (await c.get(TALK)).text

    assert "changed this agent" not in before
    assert f"{ADMIN2} changed this agent" in words_in(after)


async def test_hostile_text_is_shown_as_text(t):
    """Fails if what a person, the assistant or the agent's name says becomes markup or a link,
    or a suggested question hides a character in the box it is put in."""
    await draft(t)
    await t.chat.send(TENANT, OWNER, f"mine {EVIL}", "r1", "it-helper")
    await t.answer(
        uses("set_basics", name=EVIL[:60]),
        uses("suggest_questions", "c2", questions=[f"ask {EVIL}", "hid\u200bden"]),
        says(f"theirs {EVIL}\n\n- item {EVIL}"),
    )
    c = await t.console.signed_in(OWNER)
    async with using(c):
        shown = [await c.get(TALK), await c.get(f"{TALK}/messages?after=0")]
        link = re.findall(r'<a class="btn" href="([^"]+)" data-ask', shown[0].text)[1]
        filled = (await c.get(link)).text

    assert re.search(r'<textarea id="question"[^>]*>hid\[U\+200B\]den</textarea>', filled)
    for page in shown:
        assert "<img" not in page.text and not re.search(r"<a[^>]*evil", page.text)
        for who in ("mine", "theirs", "item", "ask"):
            assert f"{who} {EVIL}" in words_in(page.text)


# --- cards: the route behind each, then its record ---------------------------------------


async def press(c, page: str, do: str, script: bool = False):
    """Press a button of the open card on the page."""
    form = re.search(rf'<form[^>]*action="{TALK}/card".*?</form>', page, re.DOTALL)[0]
    assert re.search(rf'name="do" value="{do}"', form)
    fields = dict(re.findall(r'<input type="hidden" name="(\w+)" value="([^"]*)"', form))
    token = fields.pop("csrf")
    return await post(c, f"{TALK}/card", token, do=do, **fields)


async def through_notion(c, page: str, do: str = "open"):
    """Press the card's button, sign in to Notion, and come back."""
    leaving = forwarded_to(await press(c, page, do))
    assert urlsplit(leaving).hostname == "api.notion.com"
    state = parse_qs(urlsplit(leaving).query)["state"][0]
    return await c.get("/auth/notion/callback", params={"code": "c", "state": state})


async def submit(c, address: str, action: str, **chosen):
    """Open a page and send its form with this action, what it already holds included."""
    page = (await c.get(address)).text
    form = re.search(rf'<form[^>]*action="{re.escape(action)}".*?</form>', page, re.DOTALL)[0]
    fields = dict(re.findall(r'<input type="hidden" name="(\w+)" value="([^"]*)"', form))
    fields |= re.findall(r'<input type="text"[^>]* name="(\w+)"[^>]* value="([^"]*)"', form)
    return await post(c, action, fields.pop("csrf"), **fields | chosen)


async def connect_notion(t, c, page):
    return await through_notion(c, page, "notion")


async def connect_drive(t, c, page):
    return await press(c, page, "drive")


async def choose_pages(t, c, page):
    back = await through_notion(c, page)
    choose = f"{AGENT}/versions/1/pick/choose"
    return await submit(c, back.headers["location"], choose, pick_0="yes")


async def make_a_list(t, c, page):
    back = await through_notion(c, page)
    return await submit(c, back.headers["location"], f"{AGENT}/versions/1/pick/create", page="0")


async def choose_files(t, c, page):
    picker = (await press(c, page, "open")).headers["location"]
    return await submit(c, picker, f"{AGENT}/versions/1/drive/pick/choose", pick=FOLDER)


async def say_it_is_shared(t, c, page):
    return await press(c, page, "done")


async def ask_an_admin(t, c, page):
    return await press(c, page, "open")


async def agree(c, review: str, action: str = "turn-on"):
    """Tick what the version's page asks for, and press its button."""
    text, action = (await c.get(review)).text, f"{AGENT}/versions/1/{action}"
    form = re.search(rf'<form[^>]*action="{action}".*?</form>', text, re.DOTALL)
    boxes = re.findall(r'<input type="checkbox" name="(\w+)" value="([^"]*)"', form[0])
    ticks = {name: [v for n, v in boxes if n == name] for name, _ in boxes}
    return await submit(c, review, action, **ticks)


async def turn_on(t, c, page):
    return await agree(c, (await press(c, page, "open")).headers["location"])


async def choose_a_tab(t, c, page):
    picker = (await press(c, page, "open")).headers["location"]
    tabs = await submit(c, picker, f"{AGENT}/versions/1/drive/pick/choose", pick=SHEET)
    assert "Back to the conversation" in (await c.get(tabs.headers["location"])).text
    step = f"{AGENT}/versions/1/drive/pick/tabs"
    return await submit(c, tabs.headers["location"], step, tab_0="0")


NOTION_PAGES = uses("offer_picker", what="pages")
FILES = uses("offer_picker", what="files")
CARDS = {
    "connect Notion": (ADMIN2, uses("offer_connect"), connect_notion, "Connected: Notion"),
    "connect Drive": (ADMIN2, uses("offer_connect"), connect_drive, "Connected: Google Drive"),
    "pages": (OWNER, NOTION_PAGES, choose_pages, "Chosen: Handbook"),
    "files": (OWNER, FILES, choose_files, "Chosen: Team folder"),
    "sheet": (OWNER, FILES, choose_a_tab, "Chosen: Roster"),
    "shared": (OWNER, FILES, say_it_is_shared, "Shared"),
    "list": (
        OWNER,
        uses("offer_create_list", title="IT requests"),
        make_a_list,
        "Made the list: IT requests",
    ),
    "ask": (OWNER, uses("offer_turn_on"), ask_an_admin, "An admin was asked to turn it on"),
    "turn on": (ADMIN2, uses("offer_turn_on"), turn_on, "Turned on"),
}


async def reached(t, case: str) -> object:
    """What the route behind the card did, read where it is kept."""
    plane = t.console.plane
    record = await t.console.agents.get_version(TENANT, "it-helper", 1)
    grants = record.agent().grants
    if case == "connect Notion":
        return await plane.notion_connected(TENANT, ROOT)
    if case == "connect Drive":
        configured, connection = await plane.drive_connection_state(TENANT, ROOT)
        return configured, connection is not None
    if case == "pages":
        return [g.name for g in grants.notion_pages]
    if case in ("files", "sheet"):
        return [g.name for g in grants.drive]
    if case == "list":
        return [g.name for g in grants.notion_databases]
    return record.status


@pytest.mark.parametrize(
    ("case", "did"),
    [
        ("connect Notion", True),
        ("connect Drive", (True, True)),
        ("pages", ["Handbook"]),
        ("files", ["Team folder"]),
        ("sheet", ["Roster"]),
        ("shared", "draft"),
        ("list", ["IT requests"]),
        ("ask", "pending"),
        ("turn on", "published"),
    ],
)
async def test_a_cards_button_does_its_work_and_comes_back(t, monkeypatch, case, did):
    """Fails if a card does not do what the page it stands for does, does not return to the
    conversation, or the assistant is not told and does not go on."""
    member, offer, use, says_done = CARDS[case]
    if case in ("pages", "list"):
        monkeypatch.setenv(NOTION_ENV, "made-up")  # the organisation's Notion is connected
    if case in ("files", "sheet", "shared"):
        await t.console.plane.connect_drive(TENANT, ROOT)
    if case == "files":
        t.google.shared[drive_account_email(t.google)] = [
            DriveItem(FOLDER, "Team folder", "https://drive.example/f", "folder")
        ]
    if case == "sheet":
        t.google.shared[drive_account_email(t.google)] = [
            DriveItem(SHEET, "Roster", "https://drive.example/s", "sheet")
        ]
        t.google.add_drive_file(SHEET, "Roster", MIME_SHEET, FOLDER, [])
        t.google.add_sheet_tab(SHEET, "Staff", ["name"])
    await draft(t, member)
    await said_and_answered(t, member, offer, says("Here."))
    c = await t.console.signed_in(member)
    async with using(c):
        done = await use(t, c, (await c.get(TALK)).text)
        assert done.headers["location"] == f"{TALK}#end"
        await t.answer(says("Good, next."))
        shown = log_in((await c.get(TALK)).text)

    assert await reached(t, case) == did
    assert f"{says_done} Setup assistant: Here. Setup assistant: Good, next." in shown


@pytest.mark.parametrize("script", [False, True])
async def test_not_now_is_told_to_the_assistant_and_does_nothing_else(t, monkeypatch, script):
    """Fails if "Not now" goes on to the page behind the card, or the card stays open."""
    monkeypatch.setenv(NOTION_ENV, "made-up")
    await draft(t)
    await said_and_answered(t, OWNER, NOTION_PAGES, says("Here."))
    c = await t.console.signed_in(OWNER)
    async with using(c):
        page = (await c.get(TALK)).text
        c.headers.update({"X-Fragment": "yes"} if script else {})
        answer = await press(c, page, "declined")
        shown = answer.text if script else (await c.get(TALK)).text

    assert "Not now" in words_in(shown)
    assert f'action="{TALK}/card"' not in shown
    assert len(t.started) == 2


async def choose_an_unclear_list(t, monkeypatch) -> None:
    """A draft, and a card of the conversation to choose a list whose columns are not clear."""
    monkeypatch.setenv(NOTION_ENV, "made-up")
    people = {"Ana": {"id": "a", "type": "people"}, "Bo": {"id": "b", "type": "people"}}
    texts = {"Agent request ID": {"id": "r", "type": "rich_text"}}
    title = {"Task": {"id": "title", "type": "title"}}
    status = {"Status": {"id": "s", "type": "status", "options": ["New", "Done"]}}
    status["Status"]["complete"] = ["Done"]
    t.console.notion.add_database(LIST)
    t.console.notion.set_database_info(LIST, "Requests")
    t.console.notion.set_schema(LIST, title | status | people | texts)
    await draft(t)
    await said_and_answered(t, OWNER, uses("offer_picker", what="list"), says("Here."))


async def choose_and_answer(c) -> tuple[str, httpx.Response]:
    """Choose the list on the card, then answer what it asks: the page between, and the end."""
    back = await through_notion(c, (await c.get(TALK)).text)
    choose = f"{AGENT}/versions/1/pick/choose"
    await submit(c, back.headers["location"], choose, pick_1="yes")
    page = (await c.get(TALK)).text
    link = html.unescape(re.search(r'<a href="([^"]*)">Answer that here</a>', page)[1])
    answers = {"role_requested_by": "=Ana", "role_assignee": "=Bo"}
    return page, await submit(c, link, f"{AGENT}/versions/1/pick/list", **answers)


async def test_a_chosen_list_that_is_not_added_yet_says_so_until_it_is(t, monkeypatch):
    """Fails if a list with open questions is recorded as chosen like one the agent uses, the
    person cannot answer them and come back when the assistant does not go on, or the
    conversation still says it is to be set up once it is added."""
    await choose_an_unclear_list(t, monkeypatch)
    c = await t.console.signed_in(OWNER)
    async with using(c):
        page, done = await choose_and_answer(c)
        after = (await c.get(TALK)).text

    assert "To set up next: Requests" in log_in(page)
    assert done.headers["location"] == f"{TALK}#end"
    assert await reached(t, "list") == ["Requests"]
    assert "not added yet" not in after
    assert "To set up next" not in log_in(after) and "Chosen: Requests" in log_in(after)


async def test_a_list_that_was_taken_out_is_not_asked_about_until_it_is_chosen_again(
    t, monkeypatch
):
    """Fails if a list the person added and then removed is shown as not added yet, or one they
    choose again is not."""
    await choose_an_unclear_list(t, monkeypatch)
    c = await t.console.signed_in(OWNER)
    async with using(c):
        await choose_and_answer(c)
        remove = f"{AGENT}/versions/1/notion/remove"
        await post(c, remove, await csrf_token(c), grant_id=LIST)
        removed = (await c.get(TALK)).text
        picked = [PickedObject(LIST, "database")]
        await t.console.plane.record_grant_picks(TENANT, OWNER, "it-helper", 1, picked)
        again = (await c.get(TALK)).text

    assert await reached(t, "list") == []
    assert "not added yet" not in removed and "To set up next" not in log_in(removed)
    assert "not added yet" in again


async def test_a_card_is_not_closed_by_a_step_it_was_not_for(t, monkeypatch):
    """Fails if a page opened with another card's reference marks that card as done."""
    monkeypatch.setenv(NOTION_ENV, "made-up")
    await draft(t, ADMIN2)
    await said_and_answered(t, ADMIN2, NOTION_PAGES, says("Here."))
    c = await t.console.signed_in(ADMIN2)
    async with using(c):
        page = (await c.get(TALK)).text
        ref = re.search(r'name="card" value="([^"]+)"', page)[1]
        done = await agree(c, f"{AGENT}/versions/1?card={ref}")
        after = (await c.get(TALK)).text

    assert done.headers["location"] == f"{TALK}#end"
    assert await reached(t, "turn on") == "published"
    assert f'action="{TALK}/card"' in after


async def test_a_card_without_words_after_it_gets_no_apology(t, monkeypatch):
    """Fails if a turn that only showed a card says that it has no answer."""
    monkeypatch.setenv(NOTION_ENV, "made-up")
    await draft(t)
    nothing = LLMResponse(text=None, tool_calls=[], stop_reason="end_turn")
    await said_and_answered(t, OWNER, NOTION_PAGES, nothing)
    c = await t.console.signed_in(OWNER)
    async with using(c):
        page = (await c.get(TALK)).text

    assert "Choose pages" in log_in(page)
    assert "Sorry" not in page


async def test_an_admins_button_changes_nothing_until_they_turn_it_on(t):
    """Fails if opening the review already sends the draft, or other admins are asked about
    what this admin decides."""
    await draft(t, ADMIN2)
    await said_and_answered(t, ADMIN2, uses("offer_turn_on"), says("Here."))
    c = await t.console.signed_in(ADMIN2)
    async with using(c):
        review = (await press(c, (await c.get(TALK)).text, "open")).headers["location"]
        assert await reached(t, "turn on") == "draft"
        await agree(c, review)

    assert await reached(t, "turn on") == "published"
    await t.console.plane.review_notices.drain()
    assert t.slack.posts() == []


@pytest.mark.parametrize(("case", "status"), [("nothing ticked", 409), ("the store fails", 503)])
async def test_a_turn_on_that_fails_says_so_and_leaves_the_draft(t, monkeypatch, case, status):
    """Fails if a draft that was sent and not published is left waiting, or the person is not
    told that it is not on."""

    async def fails(*args, **kwargs):
        raise RuntimeError("the database went away")

    await draft(t, ADMIN2)
    c = await t.console.signed_in(ADMIN2)
    async with using(c):
        review, action = f"{AGENT}/versions/1?talk=yes", f"{AGENT}/versions/1/turn-on"
        if case == "nothing ticked":
            failed = await submit(c, review, action)
        else:
            monkeypatch.setattr(t.console.agents, "publish", fails)
            failed = await agree(c, review)

    assert failed.status_code == status
    assert "It is not on yet." in words_in(failed.text)
    assert f'action="{action}"' in failed.text
    assert await reached(t, "turn on") == "draft"


async def test_an_old_turn_on_button_sends_nothing(t):
    """Fails if a draft that changed after the card was shown is sent for approval unseen."""
    await draft(t)
    await said_and_answered(t, OWNER, uses("offer_turn_on"), says("Here."))
    c = await t.console.signed_in(OWNER)
    async with using(c):
        page = (await c.get(TALK)).text
        await edit_now(t.console.plane, ADMIN2, 1, helper_block() | {"actions": []})
        refused = await press(c, page, "open")

    assert refused.status_code == 409 and "Look at it again" in refused.text
    assert (await t.console.agents.get_version(TENANT, "it-helper", 1)).status == "draft"


# --- the Try box -----------------------------------------------------------------------


async def index_page(t, title: str, address: str) -> None:
    """What the agent finds when it is asked about the VPN."""
    text, embedder = "The VPN is a private network.", FakeEmbedder()
    [vector] = await embedder.embed([text])
    await t.console.knowledge.replace_page(
        TENANT,
        ids.knowledge_scope(PAGE),
        PAGE,
        title,
        address,
        "hash",
        [(text, vector)],
        PageSync(embed_model=embedder.model),
    )


async def test_a_question_to_the_draft_is_answered_in_its_box_with_sources(t):
    """Fails if a suggested question is sent by itself, the agent's answer lands among the
    assistant's words, or its source is not named."""
    await draft(t, ADMIN2, [{"id": PAGE, "name": "Handbook"}])
    await t.console.plane.record_grant_picks(
        TENANT, ADMIN2, "it-helper", 1, [PickedObject(PAGE, "page")]
    )
    await index_page(t, "VPN guide", "https://notion.example/vpn")
    await said_and_answered(
        t, ADMIN2, uses("suggest_questions", questions=["What is the VPN?"]), says("Try it.")
    )
    c = await t.console.signed_in(ADMIN2)
    async with using(c):
        page = (await c.get(TALK)).text
        link = re.search(r'<a class="btn" href="([^"]+)" data-ask', page)[1]
        filled = (await c.get(link)).text
        assert re.search(r'<textarea id="question"[^>]*>What is the VPN\?</textarea>', filled)
        assert len(t.started) == 1

        await post(
            c, f"{TALK}/try", await csrf_token(c), text="What is the VPN?", request_id="c" * 32
        )
        await t.answer(
            uses("search_knowledge", "s1", query="VPN private network"),
            says("A private network [1]."),
        )
        shown = (await c.get(TALK)).text

    box = re.search(r'<section class="tryzone".*?</section>', shown, re.DOTALL)[0]
    assert "You asked: What is the VPN?" in words_in(box)
    assert "A private network [1]." in words_in(box)
    assert shown.count("A private network [1].") == 1
    assert re.search(r'<a href="https://notion.example/vpn"[^>]*>VPN guide</a>', box)


@pytest.mark.parametrize("address", ["javascript:alert(1)", "https://[not-an-address"])
async def test_a_source_is_named_without_a_link_that_is_no_web_page(t, address):
    """Fails if a document's title becomes markup, or its address a link that runs something or
    breaks the page."""
    await draft(t, ADMIN2, [{"id": PAGE, "name": "Handbook"}])
    await t.console.plane.record_grant_picks(
        TENANT, ADMIN2, "it-helper", 1, [PickedObject(PAGE, "page")]
    )
    await index_page(t, EVIL, address)
    await t.chat.ask_draft(TENANT, ADMIN2, "it-helper", "What is the VPN?", "t1")
    await t.answer(uses("search_knowledge", "s1", query="VPN"), says("A private network [1]."))
    c = await t.console.signed_in(ADMIN2)
    async with using(c):
        page = (await c.get(TALK)).text

    sources = re.search(r'<p class="sources small">.*?</p>', page, re.DOTALL)[0]
    assert words_in(sources) == f"From {EVIL}"
    assert "<a" not in sources and "<img" not in sources


async def test_a_person_who_may_not_try_is_told_what_to_do(t):
    """Fails if a refused try loses the question or does not say how to go on."""
    await t.console.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await t.console.signed_in(OWNER)
    async with using(c):
        refused = await post(
            c, f"{TALK}/try", await csrf_token(c), text="hello agent", request_id="c" * 32
        )

    box = re.search(r'<section class="tryzone".*?</section>', refused.text, re.DOTALL)[0]
    assert "You can try it when an admin has turned it on." in words_in(box)
    assert re.search(r'<textarea id="question"[^>]*>hello agent</textarea>', box)
    assert t.started == []


async def test_the_first_admin_lands_on_the_welcome_page_until_there_is_an_agent(t):
    """Fails if a new organisation's admin has to look for where to begin, or an organisation
    with agents is greeted as a new one."""
    landed = []
    for _ in range(2):
        async with t.console.client() as c:
            done = await t.console.sign_in_as(c, ROOT)
            landed.append(done.headers["location"])
        if len(landed) == 1:
            await make_published(t.console.agents, "it-helper", helper_block())

    assert landed == [f"{UI}/welcome", f"{UI}/agents"]


@pytest.mark.parametrize("why", ["turned off", "paused", "cannot be told"])
async def test_without_setup_to_offer_the_console_leads_to_the_ordinary_pages(t, monkeypatch, why):
    """Fails if a person is led to a conversation that cannot begin, or cannot sign in or list
    the agents because the limits cannot be read."""
    if why == "turned off":
        await talk_harness(t.keys, t.console, Decimal(0))
    elif why == "cannot be told":

        async def unreadable(*args, **kwargs):
            raise RuntimeError("the database is away")

        monkeypatch.setattr(t.console.usage, "month_totals", unreadable)
    else:
        now = datetime(2026, 11, 14, 11, 0, tzinfo=UTC)
        await t.console.usage.record(usage_row("spent", SETUP_ID, cost="5", at=now))
    async with t.console.client() as c:
        landed = await t.console.sign_in_as(c, ROOT)
        led = [await c.get(f"{UI}/{page}") for page in ("agents/new", "welcome")]
        agents = (await c.get(f"{UI}/agents")).text

    assert landed.headers["location"] == f"{UI}/agents"
    assert [r.headers["location"] for r in led] == [f"{UI}/new-agent", f"{UI}/agents"]
    assert f'href="{UI}/new-agent"' in agents and "agents/new" not in agents


async def test_a_deployment_without_setup_publishes_on_the_ordinary_page(t):
    """Fails if a card's reference left in an address breaks a console that has no setup."""
    await draft(t, ADMIN2)
    await t.console.plane.submit_version(TENANT, ADMIN2, "it-helper", 1)
    t.console.app.state.deps.setup = None
    c = await t.console.signed_in(ADMIN2)
    async with using(c):
        done = await agree(c, f"{AGENT}/versions/1?card=20261114120000.1", "publish")

    assert done.headers["location"] == f"{AGENT}/versions/1?done=published"
