"""RealNotionAPI over a mocked HTTP transport, with the Notion SDK's own error types."""

import json
from datetime import UTC, datetime

import httpx
import pytest
from notion_client.errors import APIResponseError, RequestTimeoutError

from agentos.connectors.base import GrantDenied, UnknownItem
from agentos.connectors.notion import ListItem, NotionConnector, RealNotionAPI
from agentos.request_lists import RequestListRefused, RequestLists
from agentos.stores import InMemoryExternalWriteStore

DB = "11111111-2222-3333-4444-555555555555"
PAGE = {"object": "page", "id": "page-1", "url": "https://www.notion.so/page1", "properties": {}}


def api_with(handler):
    """A client whose only network is ``handler``; ``requests`` lists what it was sent."""
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.startswith("/v1/databases/"):
            return httpx.Response(200, json={"data_sources": [{"id": "ds-1"}]})
        return handler(request)

    http = httpx.AsyncClient(transport=httpx.MockTransport(record))
    return RealNotionAPI("test-token", http_client=http), requests


def page_posts(requests: list[httpx.Request]) -> list[httpx.Request]:
    return [r for r in requests if r.method == "POST" and r.url.path == "/v1/pages"]


def error_body(code: str, message: str) -> dict:
    return {"object": "error", "code": code, "message": message}


def slow(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("no answer", request=request)


@pytest.mark.parametrize(
    ("reply", "expected_error", "status"),
    [
        (
            httpx.Response(
                429, headers={"retry-after": "0"}, json=error_body("rate_limited", "slow down")
            ),
            APIResponseError,
            429,
        ),
        (
            httpx.Response(409, json=error_body("conflict_error", "try again")),
            APIResponseError,
            409,
        ),
        (slow, RequestTimeoutError, None),
    ],
)
async def test_a_failed_create_is_sent_once_and_the_sdks_own_error_comes_back(
    reply, expected_error, status
):
    """Fails if the SDK retries a page create on its own, so Temporal is not the only retrier."""
    handler = reply if callable(reply) else (lambda request: reply)
    api, requests = api_with(handler)

    with pytest.raises(expected_error) as err:
        await api.create_page(DB, {}, [])

    assert len(page_posts(requests)) == 1
    assert getattr(err.value, "status", None) == status


async def test_a_successful_create_returns_the_page_and_sends_the_body():
    """Fails if the page body or the data source parent is not what the connector passed."""
    api, requests = api_with(lambda request: httpx.Response(200, json=PAGE))
    children = [{"object": "block", "type": "paragraph", "paragraph": {"rich_text": []}}]

    page = await api.create_page(DB, {"title": {"title": []}}, children)

    assert page["id"] == "page-1"
    sent = json.loads(page_posts(requests)[0].content)
    assert sent["parent"] == {"type": "data_source_id", "data_source_id": "ds-1"}
    assert sent["children"] == children


@pytest.mark.parametrize(
    ("reply", "found"),
    [
        (
            httpx.Response(
                200,
                json={
                    "object": "data_source",
                    "id": "ds-1",
                    "title": [{"plain_text": "IT requests"}],
                },
            ),
            True,
        ),
        (
            httpx.Response(404, json=error_body("object_not_found", "Could not find data source")),
            False,
        ),
    ],
    ids=["success", "not shared"],
)
async def test_retrieve_data_source_reads_the_data_source_object(reply, found):
    """Fails if retrieve_data_source does not read /v1/data_sources/{id}, or a Notion refusal
    comes back as anything but the SDK's own error with its status."""
    api, requests = api_with(lambda request: reply)

    if found:
        source = await api.retrieve_data_source("ds-1")
        assert source["title"][0]["plain_text"] == "IT requests"
    else:
        with pytest.raises(APIResponseError) as err:
            await api.retrieve_data_source("ds-1")
        assert err.value.status == 404
    assert [r.url.path for r in requests] == ["/v1/data_sources/ds-1"]


@pytest.mark.parametrize(
    ("kind", "status", "code"),
    [
        ("database", 404, "object_not_found"),
        ("page", 403, "restricted_resource"),
        ("database", 401, "unauthorized"),
    ],
    ids=["database-gone", "page-unshared", "dead-token"],
)
async def test_a_creator_read_surfaces_notions_refusal_with_its_status(kind, status, code):
    """Fails if the nightly creator read's 403/404/401 comes back as anything but the SDK's
    own error with its status, so the check cannot tell a lost object from a dead token or a
    transient failure."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status, json=error_body(code, "the creator cannot see it"))

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    api = RealNotionAPI("creator-token", http_client=http)
    object_id = DB if kind == "database" else "page-1"
    read = api.retrieve_database if kind == "database" else api.retrieve_page

    with pytest.raises(APIResponseError) as err:
        await read(object_id)

    assert err.value.status == status
    assert requests[0].headers["authorization"] == "Bearer creator-token"
    assert [r.url.path for r in requests] == [
        f"/v1/databases/{DB}" if kind == "database" else "/v1/pages/page-1"
    ]


async def test_aclose_closes_the_creator_clients_connection_pool():
    """Fails if the nightly pass's aclose leaves the creator client's HTTP pool open."""
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda _request: httpx.Response(200)))
    api = RealNotionAPI("creator-token", http_client=http)

    await api.aclose()

    assert http.is_closed


@pytest.mark.parametrize("mention", [None, "user-1"], ids=["plain", "mention"])
async def test_create_comment_sends_the_mention_as_a_user_object(mention):
    """Fails if a mention comment does not open with a user mention object, or a plain one grows one."""
    api, requests = api_with(
        lambda request: httpx.Response(200, json={"object": "comment", "id": "c1"})
    )

    await api.create_comment("page-1", "Any update?", mention_user_id=mention)

    [sent] = [
        json.loads(r.content)
        for r in requests
        if r.method == "POST" and r.url.path == "/v1/comments"
    ]
    assert sent["parent"] == {"page_id": "page-1"}
    if mention:
        assert sent["rich_text"][0] == {
            "type": "mention",
            "mention": {"type": "user", "user": {"id": "user-1"}},
        }
        assert sent["rich_text"][1]["text"]["content"] == " Any update?"
    else:
        assert sent["rich_text"] == [{"type": "text", "text": {"content": "Any update?"}}]


async def test_the_schema_writes_send_notions_shape_and_only_they_use_the_newer_version():
    """Fails if a new list or an added column is not sent as Notion takes it, or the newer API
    version reaches a call that was built for the older one."""
    api, requests = api_with(lambda request: httpx.Response(200, json={"id": "db-new"}))
    people = {"Requested by": {"people": {}}}

    made = await api.create_database("page-1", "IT requests", "kept by the app", people)
    await api.add_properties(DB, people)
    await api.retrieve_page("page-1")

    sent = {(r.method, r.url.path): r for r in requests}
    create = sent["POST", "/v1/databases"]
    update = sent["PATCH", "/v1/data_sources/ds-1"]
    assert made == "db-new"
    assert json.loads(create.content) == {
        "parent": {"type": "page_id", "page_id": "page-1"},
        "title": [{"type": "text", "text": {"content": "IT requests"}}],
        "description": [{"type": "text", "text": {"content": "kept by the app"}}],
        "initial_data_source": {"properties": people},
    }
    assert json.loads(update.content) == {"properties": people}
    versions = {key: r.headers["notion-version"] for key, r in sent.items()}
    assert versions == {
        ("POST", "/v1/databases"): "2026-03-11",
        ("GET", f"/v1/databases/{DB}"): "2025-09-03",
        ("PATCH", "/v1/data_sources/ds-1"): "2026-03-11",
        ("GET", "/v1/pages/page-1"): "2025-09-03",
    }


async def test_the_finished_options_are_those_of_notions_complete_group():
    """Fails if the options of the Complete group are not told apart from the others."""
    status = {
        "options": [{"id": "1", "name": "New"}, {"id": "2", "name": "Fixed"}],
        "groups": [
            {"name": "To-do", "option_ids": ["1"]},
            {"name": "Complete", "option_ids": ["2"]},
        ],
    }
    source = {"properties": {"Stage": {"id": "s", "type": "status", "status": status}}}
    api, _ = api_with(lambda request: httpx.Response(200, json=source))

    schema = await api.retrieve_schema(DB)

    assert (schema["Stage"]["options"], schema["Stage"]["complete"]) == (
        ["New", "Fixed"],
        ["Fixed"],
    )


@pytest.mark.parametrize(
    ("status", "code", "next_step"),
    [
        (403, "restricted_resource", "Ask an admin to allow the connection to insert"),
        (404, "object_not_found", "add the app"),
    ],
    ids=["may not add content", "page not shared"],
)
async def test_a_refused_new_list_says_what_to_do_and_is_sent_once(status, code, next_step):
    """Fails if Notion's 403 or 404 for a new list reaches the person as an API error, as the
    other's advice, or makes the app send it again."""
    requests: list[httpx.Request] = []

    def refuse(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status, json=error_body(code, "refused"))

    http = httpx.AsyncClient(transport=httpx.MockTransport(refuse))
    api = RealNotionAPI("test-token", http_client=http)
    lists = RequestLists(lambda tenant_id: api, InMemoryExternalWriteStore(), look_interval=0)

    with pytest.raises(RequestListRefused, match=next_step):
        await lists.create("acme", "it-helper", "page-1", "IT requests")

    assert [(r.method, r.url.path) for r in requests] == [("POST", "/v1/databases")]


def listed(name: str, minute: int, made_by: str) -> dict:
    return {
        "object": "page",
        "id": name,
        "created_time": f"2026-03-02T09:{minute:02}:00.000Z",
        "created_by": {"object": "user", "id": made_by},
    }


async def test_what_was_made_in_a_list_is_read_to_the_last_page_with_who_made_it(agents):
    """Fails if a look asks Notion for other than what was made since, misses what is on the
    second page, or can't tell our own items by the bot of this very connection."""
    second = "aaaaaaaa-0000-0000-0000-000000000002"

    def notion(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/users/me":
            return httpx.Response(200, json={"object": "user", "id": "b07-1", "type": "bot"})
        last = "start_cursor" in json.loads(request.content)
        found = listed(second, 7, "b07-1") if last else listed("item-1", 5, "ana-1")
        page = {"object": "list", "results": [found], "has_more": not last}
        return httpx.Response(200, json=page | {"next_cursor": None if last else "more"})

    api, requests = api_with(notion)
    lists = NotionConnector(api, agents.agents["it-helper"].grants.notion_databases)
    since = datetime(2026, 3, 2, 9, 5, tzinfo=UTC)

    found = await lists.new_items(DB, since)

    assert found.items == [
        ListItem("item1", since, "ana1"),
        ListItem("aaaaaaaa000000000000000000000002", since.replace(minute=7), "b071"),
    ]
    assert found.own_id == "b071"
    asked = [json.loads(r.content) for r in requests if r.url.path.endswith("/query")]
    made_since = {
        "timestamp": "created_time",
        "created_time": {"on_or_after": "2026-03-02T09:05:00+00:00"},
    }
    assert asked == [{"filter": made_since}, {"filter": made_since, "start_cursor": "more"}]


async def test_what_changed_in_a_list_is_read_with_who_changed_it_last(agents):
    """Fails if a look asks for other than what changed since, misses the second page, takes an
    item nobody touched since it was made, or takes a person's change of an agent's item for the
    agent's because of the mark it carries."""
    mark = {"id": "reqid1", "type": "rich_text", "rich_text": [{"plain_text": "acme:one"}]}

    def changed(name: str, minute: int, by: str) -> dict:
        return listed(name, 5, "b07-1") | {
            "last_edited_time": f"2026-03-02T09:{minute:02}:00.000Z",
            "last_edited_by": {"object": "user", "id": by},
            "properties": {"Agent request ID": mark},
        }

    def notion(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/users/me":
            return httpx.Response(200, json={"object": "user", "id": "b07-1", "type": "bot"})
        last = "start_cursor" in json.loads(request.content)
        found = (
            [changed("item-3", 9, "b07-1")]
            if last
            else [changed("item-1", 5, "ana-1"), changed("item-2", 7, "ana-1")]
        )
        page = {"object": "list", "results": found, "has_more": not last}
        return httpx.Response(200, json=page | {"next_cursor": None if last else "more"})

    api, requests = api_with(notion)
    lists = NotionConnector(api, agents.agents["it-helper"].grants.notion_databases)
    since = datetime(2026, 3, 2, 9, 5, tzinfo=UTC)

    found = await lists.changed_items(DB, since)

    assert found.items == [
        ListItem("item2", since.replace(minute=7), "ana1"),
        ListItem("item3", since.replace(minute=9), "b071"),
    ]
    asked = [json.loads(r.content) for r in requests if r.url.path.endswith("/query")]
    changed_since = {
        "timestamp": "last_edited_time",
        "last_edited_time": {"on_or_after": "2026-03-02T09:05:00+00:00"},
    }
    assert asked == [{"filter": changed_since}, {"filter": changed_since, "start_cursor": "more"}]


@pytest.mark.parametrize(
    ("made_by", "counts_as"), [("former-bot", "b071"), ("ana-1", "ana1")], ids=["ours", "a copy"]
)
async def test_an_item_with_our_mark_is_ours_unless_a_person_made_it(agents, made_by, counts_as):
    """Fails if what an agent made before Notion was connected again starts work, or an item that
    a person copied from one of an agent's is missed."""
    mark = {"id": "reqid1", "type": "rich_text", "rich_text": [{"plain_text": "acme:one"}]}
    item = listed("item-1", 5, made_by) | {"properties": {"Agent request ID": mark}}
    users = [
        {"object": "user", "id": "ana-1", "type": "person", "person": {}},
        {"object": "user", "id": "b07-1", "type": "bot", "bot": {}},
        {"object": "user", "id": "former-bot", "type": "bot", "bot": {}},
    ]

    def notion(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/users/me":
            return httpx.Response(200, json=users[1])
        found = users if request.url.path == "/v1/users" else [item]
        page = {"object": "list", "results": found, "has_more": False, "next_cursor": None}
        return httpx.Response(200, json=page)

    api, _ = api_with(notion)
    lists = NotionConnector(api, agents.agents["it-helper"].grants.notion_databases)

    found = await lists.new_items(DB, datetime(2026, 3, 2, 9, tzinfo=UTC))

    assert [i.by for i in found.items] == [counts_as]
    assert found.own_id == "b071"


async def test_a_list_that_is_not_granted_is_not_asked_for(agents):
    """Fails if any request goes to Notion for a list the agent was not given."""
    api, requests = api_with(lambda _request: httpx.Response(200, json={}))
    lists = NotionConnector(api, agents.agents["it-helper"].grants.notion_databases)
    with pytest.raises(GrantDenied):
        await lists.new_items("99999999-8888-7777-6666-555555555555", datetime.now(UTC))
    assert requests == []


GRANTED = {"type": "data_source_id", "data_source_id": "ds-1", "database_id": DB}
ELSEWHERE = GRANTED | {"database_id": "99999999-8888-7777-6666-555555555555"}


@pytest.mark.parametrize(
    ("answer", "error"),
    [
        (httpx.Response(200, json=PAGE | {"parent": GRANTED}), None),
        (httpx.Response(200, json=PAGE | {"parent": ELSEWHERE}), UnknownItem),
        (httpx.Response(200, json=PAGE | {"parent": GRANTED, "in_trash": True}), UnknownItem),
        (httpx.Response(404, json=error_body("object_not_found", "gone")), UnknownItem),
        (httpx.Response(401, json=error_body("unauthorized", "signed out")), APIResponseError),
    ],
    ids=["granted", "another list", "trashed", "gone", "signed out"],
)
async def test_an_item_is_read_only_from_a_granted_list(agents, answer, error):
    """Fails if an item that left the agent's lists is handed out, or a lost sign-in counts as an
    item that is gone."""
    api, _ = api_with(lambda _request: answer)
    lists = NotionConnector(api, agents.agents["it-helper"].grants.notion_databases)
    if error is None:
        assert (await lists.granted_page("page-1"))["id"] == "page-1"
        return
    with pytest.raises(error):
        await lists.granted_page("page-1")


async def test_a_query_with_a_limit_stops_asking():
    """Fails if a long list is read to its end when only its first rows are wanted."""

    def rows(request: httpx.Request) -> httpx.Response:
        size = json.loads(request.content or b"{}").get("page_size", 100)
        results = [PAGE | {"id": f"page-{n}"} for n in range(size)]
        body = {"object": "list", "results": results, "has_more": True, "next_cursor": "more"}
        return httpx.Response(200, json=body)

    api, requests = api_with(rows)

    found = await api.query_database(DB, None, 150)

    assert len(found) == 150
    assert len([r for r in requests if r.url.path.endswith("/query")]) == 2
