"""The console's pages for setting an agent up by conversation, over the real functions behind
them. Fakes only: a scripted model, FakeNotionAPI, FakeGoogleAccounts and a mocked sign-in."""

import re
import secrets
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from agentos import ids
from agentos.config import parse_agents_config
from agentos.connectors.google_iam import DriveItem, FakeGoogleAccounts
from agentos.credentials import InMemoryCredentialStore, TenantCredentials
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.grant_picks import PickedObject
from agentos.knowledge.embedder import FakeEmbedder
from agentos.knowledge.store import PageSync
from agentos.notion_picker import HttpNotionOAuth, Picker, PickerConfig
from agentos.tenant_store import InMemoryTenantStore
from tests.conftest import TENANT, two_tenant_dicts
from tests.helpers.agents import edit_now, helper_block, make_published
from tests.helpers.console_harness import (
    ADMIN2,
    OTHER,
    OWNER,
    ROOT,
    ConsoleHarness,
    csrf_token,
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
PAGE, FOLDER = "aa" * 16, "drive-folder-0001"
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
        return httpx.Response(200, json={"results": [page], "has_more": False})

    config = PickerConfig("made-up-client", "made-up-secret")
    return Picker(config, HttpNotionOAuth(config, httpx.MockTransport(handler)))


@pytest.fixture
async def t():
    keys = RefreshableKeyStore({(TENANT, 1): secrets.token_bytes(32)})
    await keys.refresh()
    google = FakeGoogleAccounts()
    acme, globex = two_tenant_dicts()
    acme["admins"] = globex["admins"] = [ROOT]
    console = ConsoleHarness(
        tenant_store=InMemoryTenantStore(parse_agents_config(acme), parse_agents_config(globex)),
        picker=notion_sign_in(),
        credentials=TenantCredentials(InMemoryCredentialStore(), keys),
        drive=InMemoryDriveConnectionStore(),
        google=google,
    )
    console.notion.add_free_page(PAGE, "Handbook")
    await console.seed_members()
    harness = await talk_harness(keys, console)
    harness.google = google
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


async def test_a_first_message_posted_twice_makes_one_agent_and_the_script_is_not_needed(t):
    """Fails if opening the page makes an agent, a double post makes two agents or messages, or
    the answer does not show after a plain reload."""
    c = await t.console.signed_in(OWNER)
    async with using(c):
        new = await c.get(f"{UI}/agents/new")
        assert await t.console.agents.list_agents(TENANT) == []
        form = {"text": "an IT helper", "request_id": request_id_in(new.text, f"{UI}/agents/new")}
        token = await csrf_token(c)
        first, second = [await post(c, f"{UI}/agents/new", token, **form) for _ in range(2)]
        await t.answer(says("What should it know?"))
        page = await c.get(first.headers["location"])
        unfinished = await c.get(f"{UI}/agents/new")

    assert first.headers["location"] == second.headers["location"]
    [made] = await t.console.agents.list_agents(TENANT)
    assert log_in(page.text) == ("You: an IT helper Setup assistant: What should it know?")
    assert f"{UI}/agents/{made.agent_id}/talk" in unfinished.text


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
    """Fails if what a person, the assistant or the agent's name says becomes markup or a link."""
    await draft(t)
    await t.chat.send(TENANT, OWNER, f"mine {EVIL}", "r1", "it-helper")
    await t.answer(
        uses("set_basics", name=EVIL[:60]),
        uses("suggest_questions", "c2", questions=[f"ask {EVIL}"]),
        says(f"theirs {EVIL}\n\n- item {EVIL}"),
    )
    c = await t.console.signed_in(OWNER)
    async with using(c):
        shown = [await c.get(TALK), await c.get(f"{TALK}/messages?after=0")]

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


async def turn_on(t, c, page):
    review = (await press(c, page, "open")).headers["location"]
    text = (await c.get(review)).text
    form = re.search(rf'<form[^>]*action="{AGENT}/versions/1/publish".*?</form>', text, re.DOTALL)
    boxes = re.findall(r'<input type="checkbox" name="(\w+)" value="([^"]*)"', form[0])
    ticks = {name: [v for n, v in boxes if n == name] for name, _ in boxes}
    return await submit(c, review, f"{AGENT}/versions/1/publish", **ticks)


NOTION_PAGES = uses("offer_picker", what="pages")
FILES = uses("offer_picker", what="files")
CARDS = {
    "connect Notion": (ADMIN2, uses("offer_connect"), connect_notion, "Connected: Notion"),
    "connect Drive": (ADMIN2, uses("offer_connect"), connect_drive, "Connected: Google Drive"),
    "pages": (OWNER, NOTION_PAGES, choose_pages, "Chosen: Handbook"),
    "files": (OWNER, FILES, choose_files, "Chosen: Team folder"),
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
        return await plane.drive_connection_state(TENANT, ROOT)
    if case == "pages":
        return [g.name for g in grants.notion_pages]
    if case == "files":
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
    if case in ("files", "shared"):
        await t.console.plane.connect_drive(TENANT, ROOT)
    if case == "files":
        t.google.shared[drive_account_email(t.google)] = [
            DriveItem(FOLDER, "Team folder", "https://drive.example/f", "folder")
        ]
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


async def test_a_question_to_the_draft_is_answered_in_its_box_with_sources(t):
    """Fails if a suggested question is sent by itself, the agent's answer lands among the
    assistant's words, or its source is not named."""
    await draft(t, ADMIN2, [{"id": PAGE, "name": "Handbook"}])
    await t.console.plane.record_grant_picks(
        TENANT, ADMIN2, "it-helper", 1, [PickedObject(PAGE, "page")]
    )
    text, embedder = "The VPN is a private network.", FakeEmbedder()
    [vector] = await embedder.embed([text])
    await t.console.knowledge.replace_page(
        TENANT,
        ids.knowledge_scope(PAGE),
        PAGE,
        "VPN guide",
        "https://notion.example/vpn",
        "hash",
        [(text, vector)],
        PageSync(embed_model=embedder.model),
    )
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


async def test_a_person_who_may_not_try_is_told_what_to_do(t):
    """Fails if a refused try loses the question or does not say how to go on."""
    await t.console.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    c = await t.console.signed_in(OWNER)
    async with using(c):
        refused = await post(
            c, f"{TALK}/try", await csrf_token(c), text="hello agent", request_id="c" * 32
        )

    box = re.search(r'<section class="tryzone".*?</section>', refused.text, re.DOTALL)[0]
    assert "You can try it when an admin has published it." in words_in(box)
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
