"""RealNotionAPI over a mocked HTTP transport, with the Notion SDK's own error types."""

import json

import httpx
import pytest
from notion_client.errors import APIResponseError, RequestTimeoutError

from agentos.connectors.notion import RealNotionAPI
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
