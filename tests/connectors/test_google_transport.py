"""RealGoogleAccounts over a mocked transport, with google-auth's and requests' own
error types: one adapter answers the deployment credential refresh and the API calls."""

from __future__ import annotations

import json
import secrets
from datetime import UTC, datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from google.auth.transport.requests import AuthorizedSession, Request
from google.oauth2 import service_account

from agentos.config import CalendarGrant, DriveGrant
from agentos.connectors import calendar_errors, drive_errors
from agentos.connectors.base import (
    DEPLOYMENT_SETUP,
    ITEM,
    SIGN_IN_LOST,
    TRANSIENT,
    ConnectorError,
)
from agentos.connectors.calendar import CalendarConnector
from agentos.connectors.drive import DriveConnector, DriveReader
from agentos.connectors.google_calendar import CalendarError, DeletedEvent, NewEvent
from agentos.connectors.google_iam import (
    CLOUD_PLATFORM,
    DRIVE_SCOPES,
    LIST_CAP,
    MIME_DOC,
    MIME_FOLDER,
    MIME_SHEET,
    MIME_SLIDES,
    OAUTH_REVOKE_URL,
    OAUTH_TOKEN_URL,
    DocEdit,
    DriveFile,
    DrivePerson,
    DriveSection,
    FolderFile,
    GoogleError,
    HeaderAt,
    RealGoogleAccounts,
    SheetDate,
    SheetMetadata,
    SheetTab,
)
from agentos.credentials import (
    GOOGLE_CALENDAR_USER,
    GOOGLE_USER,
    InMemoryCredentialStore,
    TenantCredentials,
)
from agentos.drive_connections import USER, InMemoryDriveConnectionStore
from agentos.google_connections import (
    InMemoryCalendarConnectionStore,
    InMemoryGoogleAddressStore,
    google_services,
    user_refresh_tokens,
)
from tests.conftest import GLOBEX, TENANT
from tests.helpers.console_harness import Clock
from tests.helpers.google_docs import GoogleDoc, Refused
from tests.helpers.keys import RefreshableKeyStore

PROJECT = "test-project"
ACCOUNT_ID = "ag-abcdefghijklmnopqrstuvwx"
EMAIL = f"{ACCOUNT_ID}@{PROJECT}.iam.gserviceaccount.com"
# The row's stored email after a project move: the delete must target it, not the ID
# re-derived at the current project.
OTHER_EMAIL = f"{ACCOUNT_ID}@old-project.iam.gserviceaccount.com"
TOKEN_URI = "https://oauth2.googleapis.com/token"
CREATE_PATH = f"/v1/projects/{PROJECT}/serviceAccounts"
ACCOUNT_PATH = f"{CREATE_PATH}/{EMAIL}"
OTHER_ACCOUNT_PATH = f"{CREATE_PATH}/{OTHER_EMAIL}"
MINT_PATH = f"/v1/projects/-/serviceAccounts/{EMAIL}:generateAccessToken"
EXPIRES = "2026-11-20T13:00:00Z"


@pytest.fixture(scope="module")
def deployment_key() -> str:
    """A service-account JSON key with a test-generated RSA key; no real credential."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    return json.dumps(
        {
            "type": "service_account",
            "project_id": PROJECT,
            "private_key_id": "key-1",
            "private_key": pem,
            "client_email": f"deploy@{PROJECT}.iam.gserviceaccount.com",
            "token_uri": TOKEN_URI,
        }
    )


def reply(request: requests.PreparedRequest, status: int, body: dict | str) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    if isinstance(body, str):
        response._content = body.encode()
        response.headers["Content-Type"] = "text/html"
    else:
        response._content = json.dumps(body).encode()
        response.headers["Content-Type"] = "application/json"
    response.request = request
    response.url = request.url
    return response


class MockAdapter(requests.adapters.HTTPAdapter):
    """The session's only network: ``handler`` answers every request, and the requests
    sent are kept for the test to read."""

    def __init__(self, handler):
        super().__init__()
        self.handler = handler
        self.sent: list[requests.PreparedRequest] = []

    def send(self, request, **kwargs):
        self.sent.append(request)
        return self.handler(request)


def client_with(handler, deployment_key, clock=None, token_status: int = 200):
    def answered(request):
        if request.url.startswith(TOKEN_URI):
            if token_status != 200:
                return reply(request, token_status, {"error": "invalid_grant"})
            return reply(
                request,
                200,
                {"access_token": "deployment-token", "expires_in": 3600, "token_type": "Bearer"},
            )
        return handler(request)

    credentials = service_account.Credentials.from_service_account_info(
        json.loads(deployment_key), scopes=[CLOUD_PLATFORM]
    )
    adapter = MockAdapter(answered)
    # The credential refresh runs on its own session inside AuthorizedSession, so the
    # mocked adapter must be mounted there too (auth_request) — one transport for all.
    auth_session = requests.Session()
    auth_session.mount("https://", adapter)
    session = AuthorizedSession(credentials, auth_request=Request(auth_session))
    session.mount("https://", adapter)
    drive_session = requests.Session()
    drive_session.mount("https://", adapter)
    fixed = clock or (lambda: datetime(2026, 11, 20, 12, 0, tzinfo=UTC))
    return (
        RealGoogleAccounts(
            PROJECT, deployment_key, session=session, drive_session=drive_session, clock=fixed
        ),
        adapter.sent,
    )


@pytest.mark.parametrize(
    ("case", "code"),
    [
        ("created", None),
        ("already exists", None),
        ("recently deleted", "recently_deleted"),
        ("refused", "permission_denied"),
        ("bad request", "refused"),
        ("connection lost", "unavailable"),
        ("key refused", "invalid_key"),
        ("token server down", "unavailable"),
    ],
    ids=[
        "created",
        "already-exists",
        "recently-deleted",
        "refused",
        "bad-request",
        "connection-lost",
        "key-refused",
        "token-server-down",
    ],
)
async def test_create_account_sends_the_id_and_maps_googles_answers(case, code, deployment_key):
    """Fails if create does not POST the account ID to the project, a 409 does not find
    the existing account, a 409 whose get answers 404 does not read as recently deleted,
    or a refusal, a bad request, a lost connection, a refused deployment key or a token
    server fault (a retryable refresh failure) comes back as anything but a GoogleError
    with its code."""

    def handler(request):
        if request.method == "POST" and request.path_url == CREATE_PATH:
            if case == "created":
                return reply(request, 201, {"email": EMAIL, "accountId": ACCOUNT_ID})
            if case in ("already exists", "recently deleted"):
                return reply(request, 409, {"error": {"status": "ALREADY_EXISTS"}})
            if case == "refused":
                return reply(request, 403, {"error": {"status": "PERMISSION_DENIED"}})
            if case == "bad request":
                return reply(request, 400, {"error": {"status": "INVALID_ARGUMENT"}})
            raise requests.exceptions.ConnectionError("connection refused")
        if request.method == "GET" and request.path_url == ACCOUNT_PATH:
            if case == "recently deleted":
                return reply(request, 404, {"error": {"status": "NOT_FOUND"}})
            return reply(request, 200, {"email": EMAIL})
        return reply(request, 404, {"error": {"status": "NOT_FOUND"}})

    client, sent = client_with(
        handler,
        deployment_key,
        token_status={"key refused": 400, "token server down": 503}.get(case, 200),
    )
    if code is None:
        assert await client.ensure_account(ACCOUNT_ID) == EMAIL
    else:
        with pytest.raises(GoogleError) as err:
            await client.ensure_account(ACCOUNT_ID)
        assert err.value.code == code
    if case == "created":
        posts = [r for r in sent if r.method == "POST" and r.path_url == CREATE_PATH]
        assert len(posts) == 1
        assert json.loads(posts[0].body)["accountId"] == ACCOUNT_ID
    if case in ("already exists", "recently deleted"):
        assert [r.method for r in sent if r.path_url in (CREATE_PATH, ACCOUNT_PATH)] == [
            "POST",
            "GET",
        ]


@pytest.mark.parametrize(
    ("status", "expected"),
    [(200, True), (404, False), (403, "permission_denied")],
    ids=["deleted", "already-gone", "refused"],
)
async def test_delete_account_maps_gone_to_false_and_a_refusal_to_its_code(
    status, expected, deployment_key
):
    """Fails if a delete does not target the stored email it is given, a deleted account
    does not read as deleted, a 404 raises instead of reading as already gone, or a
    refusal comes back as anything but its GoogleError code."""
    client, sent = client_with(lambda request: reply(request, status, {}), deployment_key)
    if isinstance(expected, bool):
        assert await client.delete_account(OTHER_EMAIL) is expected
    else:
        with pytest.raises(GoogleError) as err:
            await client.delete_account(OTHER_EMAIL)
        assert err.value.code == expected
    assert [r.method for r in sent if r.path_url == OTHER_ACCOUNT_PATH] == ["DELETE"]


@pytest.mark.parametrize(
    "case",
    [
        "create without email",
        "create not json",
        "mint without token",
        "list not json",
        "file without name",
    ],
    ids=[
        "create-missing-email",
        "create-not-json",
        "mint-missing-token",
        "list-not-json",
        "file-missing-name",
    ],
)
async def test_a_2xx_body_missing_a_field_or_not_json_reads_as_unavailable(case, deployment_key):
    """Fails if a 2xx answer with a missing field or a non-JSON body escapes as anything
    but GoogleError('unavailable')."""

    def handler(request):
        if request.method == "POST" and request.path_url == CREATE_PATH:
            if case == "create without email":
                return reply(request, 201, {})
            return reply(request, 201, "<html>maintenance</html>")
        if request.path_url == MINT_PATH:
            if case == "mint without token":
                return reply(request, 200, {})
            return reply(request, 200, {"accessToken": "tenant-token", "expireTime": EXPIRES})
        if request.path_url.startswith("/drive/v3/files"):
            if case == "list not json":
                return reply(request, 200, "<html>maintenance</html>")
            return reply(request, 200, {"files": [{"id": "f1"}]})
        return reply(request, 200, {"drives": []})

    client, _sent = client_with(handler, deployment_key)
    with pytest.raises(GoogleError) as err:
        if case.startswith("create"):
            await client.ensure_account(ACCOUNT_ID)
        else:
            await client.list_shared(EMAIL)
    assert err.value.code == "unavailable"


@pytest.mark.parametrize(
    ("kind", "names", "not_names"),
    [("iam", "deployment", "sharing"), ("drive", "sharing", "deployment")],
    ids=["iam", "drive"],
)
async def test_a_refusal_words_the_deployment_role_on_iam_and_the_accounts_access_on_drive(
    kind, names, not_names, deployment_key
):
    """Fails if a 401/403 names the deployment account's role on a Drive call or the
    tenant account's refused access on an IAM call."""

    def handler(request):
        if kind == "iam":
            return reply(request, 403, {"error": {"status": "PERMISSION_DENIED"}})
        if request.path_url == MINT_PATH:
            return reply(request, 200, {"accessToken": "tenant-token", "expireTime": EXPIRES})
        return reply(request, 403, {"error": {"status": "PERMISSION_DENIED"}})

    client, _sent = client_with(handler, deployment_key)
    with pytest.raises(GoogleError) as err:
        if kind == "iam":
            await client.ensure_account(ACCOUNT_ID)
        else:
            await client.list_shared(EMAIL)
    assert err.value.code == "permission_denied"
    assert names in str(err.value)
    assert not_names not in str(err.value)


async def test_listing_mints_a_drive_token_once_and_reuses_it_until_it_expires(deployment_key):
    """Fails if every list mints a new token, the mint asks for scopes other than the
    Drive scope, the list does not carry the minted token, or an expired token is
    reused."""
    clock = Clock()
    clock.now = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)

    def handler(request):
        if request.method == "POST" and request.path_url == MINT_PATH:
            return reply(
                request,
                200,
                {"accessToken": "tenant-token", "expireTime": EXPIRES},
            )
        if request.path_url.startswith("/drive/v3/files"):
            return reply(request, 200, {"files": []})
        if request.path_url.startswith("/drive/v3/drives"):
            return reply(request, 200, {"drives": []})
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key, clock=clock)
    await client.list_shared(EMAIL)
    clock.advance(minutes=58)  # 12:58, within a minute of the 13:00 expiry
    await client.list_shared(EMAIL)
    mints = [r for r in sent if r.path_url == MINT_PATH]
    assert len(mints) == 1
    assert json.loads(mints[0].body)["scope"] == list(DRIVE_SCOPES)
    files = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert files[0].headers["Authorization"] == "Bearer tenant-token"
    clock.advance(minutes=2)  # 13:00, expired
    await client.list_shared(EMAIL)
    assert len([r for r in sent if r.path_url == MINT_PATH]) == 2


@pytest.mark.parametrize("is_drive_root", [True, False], ids=["shared-drive-root", "folder"])
async def test_listing_one_folder_reads_drives_get_first_and_lists_a_drive_root_drive_scoped(
    is_drive_root, deployment_key
):
    """Fails if a shared drive's root is listed without the drive-scoped query, a plain folder
    (drives.get 404, then files.get) is listed drive-scoped, the level is not ordered folders
    first, or a full page does not stop at the cap and say there is more."""
    children = [
        {"id": f"c{i}", "name": f"n{i}", "mimeType": MIME_DOC, "driveId": "node-1"}
        for i in range(LIST_CAP)
    ]

    def handler(request):
        if request.path_url == MINT_PATH:
            return reply(request, 200, {"accessToken": "tenant-token", "expireTime": EXPIRES})
        if request.path_url.startswith("/drive/v3/drives/node-1"):
            if is_drive_root:
                return reply(request, 200, {"id": "node-1", "name": "Team drive"})
            return reply(request, 404, {"error": {"code": 404}})
        if request.path_url.startswith("/drive/v3/files/node-1"):
            return reply(request, 200, {"id": "node-1"})
        return reply(request, 200, {"files": children, "nextPageToken": "more"})

    client, sent = client_with(handler, deployment_key)
    listing = await client.list_folder(EMAIL, "node-1")
    assert len(listing.items) == LIST_CAP and listing.more is True
    assert listing.items[0].drive_id == "node-1"
    reads = [p for p in (urlsplit(r.url).path for r in sent) if p.startswith("/drive/")]
    expected = ["/drive/v3/drives/node-1"]
    expected += [] if is_drive_root else ["/drive/v3/files/node-1"]
    assert reads == [*expected, "/drive/v3/files"]
    query = parse_qs(urlsplit(sent[-1].url).query)
    assert query["q"] == ["'node-1' in parents and trashed=false"]
    assert query["orderBy"] == ["folder,name"]
    assert query["pageSize"] == [str(LIST_CAP)]
    if is_drive_root:
        assert (query["corpora"], query["driveId"]) == (["drive"], ["node-1"])
    else:
        assert "corpora" not in query and "driveId" not in query


async def test_a_recreated_account_mints_a_fresh_token(deployment_key):
    """Fails if a list after a delete and a re-create reuses the deleted account's
    cached token."""
    mints = 0

    def handler(request):
        nonlocal mints
        if request.path_url == MINT_PATH:
            mints += 1
            return reply(
                request, 200, {"accessToken": f"tenant-token-{mints}", "expireTime": EXPIRES}
            )
        if request.method == "POST" and request.path_url == CREATE_PATH:
            return reply(request, 201, {"email": EMAIL})
        if request.method == "DELETE":
            return reply(request, 200, {})
        if request.path_url.startswith("/drive/v3/files"):
            return reply(request, 200, {"files": []})
        return reply(request, 200, {"drives": []})

    client, sent = client_with(handler, deployment_key)
    await client.list_shared(EMAIL)
    await client.delete_account(EMAIL)
    await client.ensure_account(ACCOUNT_ID)
    await client.list_shared(EMAIL)
    assert mints == 2
    files = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert files[-1].headers["Authorization"] == "Bearer tenant-token-2"


async def test_two_accounts_keep_separate_cached_tokens(deployment_key):
    """Fails if one account's list reuses another account's token or evicts it."""

    def handler(request):
        if ":generateAccessToken" in request.path_url:
            email = request.path_url.split("/serviceAccounts/")[1].split(":generateAccessToken")[0]
            return reply(request, 200, {"accessToken": f"token-{email}", "expireTime": EXPIRES})
        if request.path_url.startswith("/drive/v3/files"):
            return reply(request, 200, {"files": []})
        return reply(request, 200, {"drives": []})

    client, sent = client_with(handler, deployment_key)
    await client.list_shared(EMAIL)
    await client.list_shared(OTHER_EMAIL)
    await client.list_shared(EMAIL)
    mints = [r for r in sent if ":generateAccessToken" in r.path_url]
    assert len(mints) == 2
    files = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert [r.headers["Authorization"] for r in files] == [
        f"Bearer token-{EMAIL}",
        f"Bearer token-{OTHER_EMAIL}",
        f"Bearer token-{EMAIL}",
    ]


async def test_listing_stops_at_the_first_100_items_and_says_there_are_more(deployment_key):
    """Fails if a list with more than 100 items shared fetches a second page, returns
    more than the first 100 items, or does not say there are more."""

    def handler(request):
        if request.path_url == MINT_PATH:
            return reply(request, 200, {"accessToken": "tenant-token", "expireTime": EXPIRES})
        if request.path_url.startswith("/drive/v3/files"):
            return reply(
                request,
                200,
                {
                    "files": [{"id": f"f{i}", "name": f"File {i}"} for i in range(100)],
                    "nextPageToken": "p2",
                },
            )
        return reply(request, 200, {"drives": [{"id": "d1", "name": "Team drive"}]})

    client, sent = client_with(handler, deployment_key)
    listing = await client.list_shared(EMAIL)
    assert len(listing.items) == 100
    assert listing.more is True
    assert listing.items[0].id == "f0"
    assert listing.items[-1].id == "f99"
    pages = [r for r in sent if r.path_url.startswith("/drive/v3/")]
    assert len(pages) == 1


async def test_listing_pages_files_and_shared_drives_into_names_ids_and_links(deployment_key):
    """Fails if listing stops at the first page of files, misses the shared drives the
    account is a member of, drops the shared drive a file sits in, or returns anything but
    names, IDs, links and shared-drive IDs."""

    def handler(request):
        if request.path_url.startswith("/drive/v3/files"):
            if "pageToken=p2" in request.path_url:
                return reply(
                    request,
                    200,
                    {
                        "files": [
                            {
                                "id": "f2",
                                "name": "Roster",
                                "webViewLink": "https://drive.google.com/file/d/f2",
                            }
                        ]
                    },
                )
            return reply(
                request,
                200,
                {
                    "files": [
                        {
                            "id": "f1",
                            "name": "Guide",
                            "webViewLink": "https://drive.google.com/file/d/f1",
                            "driveId": "d1",
                        }
                    ],
                    "nextPageToken": "p2",
                },
            )
        if request.path_url.startswith("/drive/v3/drives"):
            return reply(request, 200, {"drives": [{"id": "d1", "name": "Team drive"}]})
        if request.method == "POST":
            return reply(
                request,
                200,
                {"accessToken": "tenant-token", "expireTime": EXPIRES},
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    listing = await client.list_shared(EMAIL)
    assert [(i.id, i.name, i.link, i.kind, i.drive_id) for i in listing.items] == [
        ("f1", "Guide", "https://drive.google.com/file/d/f1", "file", "d1"),
        ("f2", "Roster", "https://drive.google.com/file/d/f2", "file", ""),
        ("d1", "Team drive", "https://drive.google.com/drive/folders/d1", "shared_drive", ""),
    ]
    assert listing.more is False
    files = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert len(files) == 2
    assert "sharedWithMe" in files[0].path_url
    assert "includeItemsFromAllDrives=true" in files[0].path_url
    assert "driveId" in files[0].path_url


# --- the Drive read surface (knowledge) ---------------------------------------------------


def _mint(request):
    if request.path_url == MINT_PATH:
        return reply(request, 200, {"accessToken": "tenant-token", "expireTime": EXPIRES})
    return None


async def test_list_children_pages_through_and_returns_metadata(deployment_key):
    """Fails if listing a folder's children stops at the first page, does not ask for the
    folder's non-trashed children, or drops the metadata the walk needs."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/drive/v3/files"):
            if "pageToken=p2" in request.path_url:
                return reply(
                    request,
                    200,
                    {
                        "files": [
                            {"id": "f2", "name": "Sheet", "mimeType": MIME_SHEET, "version": "3"}
                        ]
                    },
                )
            return reply(
                request,
                200,
                {
                    "files": [{"id": "f1", "name": "Doc", "mimeType": MIME_DOC, "version": "2"}],
                    "nextPageToken": "p2",
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    children = await client.list_children(EMAIL, "folder-1")
    assert [(c.id, c.mime_type, c.version) for c in children] == [
        ("f1", MIME_DOC, "2"),
        ("f2", MIME_SHEET, "3"),
    ]
    lists = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert len(lists) == 2
    assert "folder-1" in lists[0].path_url and "trashed" in lists[0].path_url
    assert lists[0].headers["Authorization"] == "Bearer tenant-token"


async def test_a_folder_s_files_are_listed_whole_with_when_each_was_made_and_our_mark(
    deployment_key,
):
    """Fails if the look for new files stops at the first page, asks for what is in the bin, or
    doesn't ask when a file was made and which marks we put on it."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        file = {"mimeType": MIME_DOC, "createdTime": "2026-12-21T01:02:03.456Z"}
        if "pageToken=p2" in request.path_url:
            marked = file | {"id": "f2", "appProperties": {"agentos_write": "abc"}}
            return reply(request, 200, {"files": [marked]})
        return reply(request, 200, {"files": [file | {"id": "f1"}], "nextPageToken": "p2"})

    client, sent = client_with(handler, deployment_key)
    made = datetime(2026, 12, 21, 1, 2, 3, 456000, tzinfo=UTC)
    assert await client.list_folder_files(EMAIL, "folder-1") == [
        FolderFile("f1", MIME_DOC, made),
        FolderFile("f2", MIME_DOC, made, frozenset({"agentos_write"})),
    ]
    lists = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert len(lists) == 2
    for request in lists:
        asked = parse_qs(urlsplit(request.path_url).query)
        assert asked["q"] == ["'folder-1' in parents and trashed=false"]
        assert asked["fields"] == ["nextPageToken,files(id,mimeType,createdTime,appProperties)"]
        assert asked["includeItemsFromAllDrives"] == asked["supportsAllDrives"] == ["true"]
        assert request.headers["Authorization"] == "Bearer tenant-token"


async def test_get_file_says_who_owns_and_last_edited_the_file(deployment_key):
    """Fails if who owns or last changed a file is not asked for, our own account is not told
    from a person, or an address Google does not show reads as one."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        people = {
            "owners": [{"emailAddress": "ann@example.com", "me": False}, {"me": False}],
            "lastModifyingUser": {"emailAddress": EMAIL, "me": True},
        }
        return reply(request, 200, {"id": "f1", "name": "Doc", "mimeType": MIME_DOC} | people)

    client, sent = client_with(handler, deployment_key)

    file = await client.get_file(EMAIL, "f1")

    assert file.owners == (DrivePerson("ann@example.com"), DrivePerson(None))
    assert file.last_editor == DrivePerson(EMAIL, is_us=True)
    [asked] = [r for r in sent if r.path_url.startswith("/drive/v3/files/f1")]
    fields = parse_qs(urlsplit(asked.path_url).query)["fields"][0]
    assert "owners(emailAddress,me)" in fields and "lastModifyingUser(emailAddress,me)" in fields


@pytest.mark.parametrize(("status", "gone"), [(200, False), (404, True), (403, True)])
async def test_get_file_returns_metadata_or_maps_gone_and_refused(deployment_key, status, gone):
    """Fails if files.get does not return the metadata with its parents and the tenant's
    token, or a 404/403 is not a GoogleError carrying its status so the caller can classify
    the refusal."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if status == 200:
            return reply(
                request,
                200,
                {
                    "id": "f1",
                    "name": "Doc",
                    "mimeType": MIME_DOC,
                    "version": "7",
                    "webViewLink": "https://drive/f1",
                    "trashed": False,
                    "parents": ["folder-1"],
                },
            )
        return reply(request, status, {"error": {"status": "NOT_FOUND"}})

    client, sent = client_with(handler, deployment_key)
    if not gone:
        assert await client.get_file(EMAIL, "f1") == DriveFile(
            "f1",
            "Doc",
            MIME_DOC,
            version="7",
            web_view_link="https://drive/f1",
            parents=("folder-1",),
        )
    else:
        with pytest.raises(GoogleError) as err:
            await client.get_file(EMAIL, "f1")
        assert err.value.status == status
    gets = [r for r in sent if r.path_url.startswith("/drive/v3/files/f1")]
    assert gets[0].headers["Authorization"] == "Bearer tenant-token"
    assert "parents" in gets[0].path_url


@pytest.mark.parametrize(
    ("reason", "retryable", "gone"),
    [
        ("userRateLimitExceeded", True, False),
        ("rateLimitExceeded", True, False),
        ("quotaExceeded", True, False),
        ("SERVICE_DISABLED", False, False),
        ("accessNotConfigured", False, False),
        ("insufficientFilePermissions", False, True),
        ("forbidden", False, True),
        (None, False, True),
    ],
)
async def test_a_403_is_classified_by_its_reason(deployment_key, reason, retryable, gone):
    """Fails if a quota 403 reads as gone or final, a disabled-API 403 reads as gone, a
    sharing-loss 403 (or one with no reason) reads as retryable or kept, or a quota wait
    Google named is dropped."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        errors = [{"reason": reason}] if reason is not None else []
        response = reply(request, 403, {"error": {"errors": errors}})
        response.headers["Retry-After"] = "7"
        return response

    client, _sent = client_with(handler, deployment_key)
    with pytest.raises(GoogleError) as err:
        await client.get_file(EMAIL, "f1")
    assert err.value.status == 403
    assert drive_errors.entry_for(err.value).retryable is retryable
    assert drive_errors.is_gone(err.value) is gone
    delayed = drive_errors.retry_failure(err.value)
    if retryable:
        assert delayed is not None
        assert delayed.next_retry_delay == timedelta(seconds=7)
    else:
        assert delayed is None


async def test_the_shared_drive_surface_reads_drive_scoped_with_the_tenant_token(deployment_key):
    """Fails if a shared drive's root is not read with drives.get, its children are not
    listed with corpora=drive and the drive's ID, or either call carries another token."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/drive/v3/drives/d1"):
            return reply(request, 200, {"id": "d1", "name": "Team drive"})
        if request.path_url.startswith("/drive/v3/files"):
            return reply(
                request,
                200,
                {"files": [{"id": "f1", "name": "Doc", "mimeType": MIME_DOC, "version": "2"}]},
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    root = await client.get_drive(EMAIL, "d1")
    children = await client.list_drive_children(EMAIL, "d1")
    assert (root.id, root.name, root.mime_type) == ("d1", "Team drive", MIME_FOLDER)
    assert [(c.id, c.version) for c in children] == [("f1", "2")]
    gets = [r for r in sent if r.path_url.startswith("/drive/v3/drives/d1")]
    lists = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert len(gets) == 1 and len(lists) == 1
    assert gets[0].headers["Authorization"] == "Bearer tenant-token"
    assert lists[0].headers["Authorization"] == "Bearer tenant-token"
    assert "corpora=drive" in lists[0].path_url and "driveId=d1" in lists[0].path_url
    assert "includeItemsFromAllDrives=true" in lists[0].path_url
    assert "supportsAllDrives=true" in lists[0].path_url


async def test_resolving_a_shared_drive_file_never_gets_the_drive_root(deployment_key):
    """Fails if resolve_item sends files.get for a granted shared drive's root (not a
    file, 404 at Google) instead of matching the grant by ID."""
    file_id, drive_id = "shared-file-0001", "shared-drive-0001"

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith(f"/drive/v3/files/{file_id}"):
            return reply(
                request,
                200,
                {
                    "id": file_id,
                    "name": "Shared guide",
                    "mimeType": MIME_DOC,
                    "webViewLink": f"https://drive/{file_id}",
                    "trashed": False,
                    "parents": [drive_id],
                },
            )
        return reply(request, 404, {"error": {"status": "NOT_FOUND"}})

    client, sent = client_with(handler, deployment_key)
    conn = DriveConnector(
        DriveReader(client, EMAIL), [DriveGrant(drive_id, "Team drive", "shared_drive")]
    )

    item = await conn.resolve_item(file_id)

    assert (item.page_id, item.title) == (file_id, "Shared guide")
    gets = [r.path_url.split("?")[0] for r in sent if r.path_url.startswith("/drive/v3/files/")]
    assert gets == [f"/drive/v3/files/{file_id}"]


@pytest.mark.parametrize("mime", [MIME_DOC, MIME_SLIDES], ids=["doc", "slides"])
async def test_export_doc_and_slides_as_plain_text(deployment_key, mime):
    """Fails if a Doc or Slides export does not ask Drive for text/plain, or returns
    anything but the exported text."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/drive/v3/files/f1/export"):
            return reply(request, 200, "the exported text")
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    sections = await client.export_file(EMAIL, "f1", mime)
    assert sections == [DriveSection("", "the exported text")]
    exports = [r for r in sent if "/export" in r.path_url]
    assert len(exports) == 1 and "mimeType=text" in exports[0].path_url
    assert exports[0].headers["Authorization"] == "Bearer tenant-token"


async def test_export_sheet_reads_every_tab_as_csv_with_its_name(deployment_key):
    """Fails if a Sheet export uses Drive's first-tab-only CSV export, or drops a tab's
    name or rows."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/v4/spreadsheets/f1"):
            return reply(
                request,
                200,
                {
                    "sheets": [
                        {
                            "properties": {"title": "Q1"},
                            "data": [
                                {
                                    "rowData": [
                                        {
                                            "values": [
                                                {"formattedValue": "name"},
                                                {"formattedValue": "role"},
                                            ]
                                        },
                                        {
                                            "values": [
                                                {"formattedValue": "alice"},
                                                {"formattedValue": "eng"},
                                            ]
                                        },
                                    ]
                                }
                            ],
                        },
                        {
                            "properties": {"title": "Q2"},
                            "data": [{"rowData": [{"values": [{"formattedValue": "bob"}]}]}],
                        },
                    ]
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    sections = await client.export_file(EMAIL, "f1", MIME_SHEET)
    assert [(s.heading, s.text) for s in sections] == [
        ("Q1", "name,role\nalice,eng\n"),
        ("Q2", "bob\n"),
    ]
    assert not any("/export" in r.path_url for r in sent)
    sheets = [r for r in sent if r.path_url.startswith("/v4/spreadsheets/f1")]
    assert sheets[0].headers["Authorization"] == "Bearer tenant-token"


# --- the comment write surface (D-47) ----------------------------------------------------


@pytest.mark.parametrize(
    "case",
    ["create", "list pages", "create 403", "create 404", "list 403"],
    ids=["create", "list-pages", "create-refused", "create-gone", "list-refused"],
)
async def test_comments_create_and_list_page_with_the_tenant_token_and_map_refusals(
    deployment_key, case
):
    """Fails if comments.create does not post the content with the tenant's token, the
    comment list stops at its first page or drops who wrote each comment, or a 403/404
    is not a GoogleError carrying its status so the error table reads it as gone."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/drive/v3/files/f1/comments"):
            if request.method == "POST":
                if case == "create 403":
                    return reply(
                        request,
                        403,
                        {"error": {"errors": [{"reason": "insufficientFilePermissions"}]}},
                    )
                if case == "create 404":
                    return reply(request, 404, {"error": {"status": "NOT_FOUND"}})
                return reply(request, 200, {"id": "c1"})
            if case == "list 403":
                return reply(request, 403, {"error": {"errors": [{"reason": "forbidden"}]}})
            if "pageToken=p2" in request.path_url:
                return reply(
                    request,
                    200,
                    {"comments": [{"id": "c2", "content": "second", "author": {"me": True}}]},
                )
            return reply(
                request,
                200,
                {
                    "comments": [{"id": "c1", "content": "first", "author": {"me": False}}],
                    "nextPageToken": "p2",
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    if case == "create":
        assert await client.create_comment(EMAIL, "f1", "the text") == "c1"
        posts = [r for r in sent if r.method == "POST" and "/comments" in r.path_url]
        assert len(posts) == 1
        assert json.loads(posts[0].body) == {"content": "the text"}
        assert posts[0].headers["Authorization"] == "Bearer tenant-token"
        assert "supportsAllDrives=true" in posts[0].path_url
    elif case == "list pages":
        comments = await client.list_comments(EMAIL, "f1")
        assert [(c.id, c.content, c.mine) for c in comments] == [
            ("c1", "first", False),
            ("c2", "second", True),
        ]
        lists = [r for r in sent if r.method == "GET" and "/comments" in r.path_url]
        assert len(lists) == 2
        assert lists[0].headers["Authorization"] == "Bearer tenant-token"
    else:
        with pytest.raises(GoogleError) as err:
            if case.startswith("create"):
                await client.create_comment(EMAIL, "f1", "the text")
            else:
                await client.list_comments(EMAIL, "f1")
        assert err.value.status == int(case.split()[-1])
        assert drive_errors.is_gone(err.value)


# --- the Sheet append write surface (D-48) -----------------------------------------------


@pytest.mark.parametrize(("first_column", "padding"), [("A", 0), ("C", 2)], ids=["a", "c"])
async def test_append_sends_one_atomic_batchupdate_with_the_row_and_its_metadata(
    deployment_key, first_column, padding
):
    """Fails if the append is not one batchUpdate carrying appendCells and
    createDeveloperMetadata on the appended row, with the tenant's token, or the created
    metadata's ID is not returned, or a header starting in column C gets no empty cells
    before the row's values."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url == "/v4/spreadsheets/f1:batchUpdate":
            return reply(
                request,
                200,
                {
                    "replies": [
                        {},
                        {"createDeveloperMetadata": {"developerMetadata": {"metadataId": 7}}},
                    ]
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    made = await client.append_sheet_row(
        EMAIL, "f1", 42, ["bob", "people"], 2, "agentos-write", "hash", first_column
    )

    assert made == "7"
    posts = [
        r for r in sent if r.method == "POST" and r.path_url == "/v4/spreadsheets/f1:batchUpdate"
    ]
    assert len(posts) == 1
    assert posts[0].headers["Authorization"] == "Bearer tenant-token"
    requests = json.loads(posts[0].body)["requests"]
    assert requests[0] == {
        "appendCells": {
            "sheetId": 42,
            "rows": [
                {
                    "values": [{}] * padding
                    + [
                        {"userEnteredValue": {"stringValue": "bob"}},
                        {"userEnteredValue": {"stringValue": "people"}},
                    ]
                }
            ],
            "fields": "userEnteredValue",
        }
    }
    assert requests[1] == {
        "createDeveloperMetadata": {
            "developerMetadata": {
                "metadataKey": "agentos-write",
                "metadataValue": "hash",
                "visibility": "DOCUMENT",
                "location": {
                    "dimensionRange": {
                        "sheetId": 42,
                        "dimension": "ROWS",
                        "startIndex": 2,
                        "endIndex": 3,
                    }
                },
            }
        }
    }


@pytest.mark.parametrize("found", [True, False], ids=["found", "not-found"])
async def test_metadata_search_posts_the_key_and_value_and_maps_matches(deployment_key, found):
    """Fails if the marker lookup does not search developer metadata by the key and value
    with the tenant's token, or returns anything but the matching entries (none when absent)."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url == "/v4/spreadsheets/f1/developerMetadata:search":
            if not found:
                return reply(request, 200, {"matchedDeveloperMetadata": []})
            return reply(
                request,
                200,
                {
                    "matchedDeveloperMetadata": [
                        {
                            "developerMetadata": {
                                "metadataId": 7,
                                "metadataKey": "agentos-write",
                                "metadataValue": "hash",
                                "location": {"dimensionRange": {"startIndex": 2}},
                            }
                        }
                    ]
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    matches = await client.search_sheet_metadata(EMAIL, "f1", "agentos-write", "hash")

    assert matches == ([SheetMetadata(7, "agentos-write", "hash", 2)] if found else [])
    posts = [r for r in sent if r.path_url == "/v4/spreadsheets/f1/developerMetadata:search"]
    assert len(posts) == 1
    assert posts[0].headers["Authorization"] == "Bearer tenant-token"
    assert json.loads(posts[0].body) == {
        "dataFilters": [
            {"developerMetadataLookup": {"metadataKey": "agentos-write", "metadataValue": "hash"}}
        ]
    }


@pytest.mark.parametrize(
    "case",
    ["tab", "header only", "recorded place", "missing tab"],
    ids=["tab", "header-only", "recorded-place", "missing-tab"],
)
async def test_read_sheet_returns_the_tabs_id_header_and_data_row_count(deployment_key, case):
    """Fails if the header read asks for every tab instead of the granted one (ranges), asks
    for more than the first 20 rows on a scan or more than the recorded span on a check,
    drops the tab's ID, header or data-row count, or a missing tab reads as anything but a
    refusal."""
    header_row = {"values": [{"formattedValue": "name"}, {"formattedValue": "role"}]}
    data_row = {"values": [{"formattedValue": "alice"}, {"formattedValue": "eng"}]}

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/v4/spreadsheets/f1"):
            query = parse_qs(urlsplit(request.path_url).query)
            # Google answers a ranges read with the asked rows alone.
            rows = [header_row] if query.get("ranges") == ["'Q1'!C3:D3"] else [header_row, data_row]
            return reply(
                request,
                200,
                {
                    "sheets": [
                        {
                            "properties": {"sheetId": 42, "title": "Q1"},
                            "data": [{"rowData": rows}],
                        }
                    ]
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    if case == "tab":
        assert await client.read_sheet(EMAIL, "f1", "Q1") == SheetTab(42, ("name", "role"), 2)
    elif case == "header only":
        assert await client.read_sheet(EMAIL, "f1", "Q1", header_only=True) == SheetTab(
            42, ("name", "role"), 2
        )
    elif case == "recorded place":
        at = HeaderAt(3, "C", 2)
        assert await client.read_sheet(
            EMAIL, "f1", "Q1", header_only=True, header_at=at
        ) == SheetTab(42, ("name", "role"), 1, 3, "C")
    else:
        with pytest.raises(GoogleError) as err:
            await client.read_sheet(EMAIL, "f1", "Q9")
        assert err.value.status == 400
    gets = [r for r in sent if r.path_url.startswith("/v4/spreadsheets/f1")]
    assert gets[0].headers["Authorization"] == "Bearer tenant-token"
    assert "sheetId" in gets[0].path_url and "rowData" in gets[0].path_url
    query = parse_qs(urlsplit(gets[0].path_url).query)
    if case == "tab":
        assert query["ranges"] == ["'Q1'"]
    elif case == "header only":
        assert query["ranges"] == ["'Q1'!1:20"]
    elif case == "recorded place":
        assert query["ranges"] == ["'Q1'!C3:D3"]
    else:
        assert query["ranges"] == ["'Q9'"]


async def test_a_date_is_sent_with_its_format_and_the_rows_other_formats_are_kept(
    deployment_key,
):
    """Fails if a column is read as a date column when its last value is not a DATE number (a
    time, a date-time or text), one ISO date typed as text hides the dates above it, a date is sent without its serial and format, or sending it
    clears the format the row's other cells already had."""
    money = {"type": "CURRENCY", "pattern": "$0.00"}

    def cell(text, kind=None, number=45000):
        made = {"formattedValue": text}
        if kind:
            made["effectiveValue"] = {"numberValue": number}
            made["effectiveFormat"] = {"numberFormat": {"type": kind, "pattern": kind.lower()}}
        return made

    names = ["due", "at", "stamp", "note", "cost"]
    rows = [
        {"values": [cell(name) for name in names]},
        {
            "values": [
                cell("d", "DATE"),
                cell("t", "TIME"),
                cell("s", "DATE_TIME"),
                cell("n", "DATE"),
                cell("$1", "CURRENCY"),
            ]
        },
        {"values": [cell("2026-01-05"), {}, {}, cell("later")]},
        {"values": [{}, {}, {}, {}, {"userEnteredFormat": {"numberFormat": money}}]},
    ]

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url == "/v4/spreadsheets/f1:batchUpdate":
            made = {"createDeveloperMetadata": {"developerMetadata": {"metadataId": 7}}}
            return reply(request, 200, {"replies": [{}, made]})
        if request.path_url.startswith("/v4/spreadsheets/f1"):
            tab = {"properties": {"sheetId": 42, "title": "Q1"}, "data": [{"rowData": rows}]}
            return reply(request, 200, {"sheets": [tab]})
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    sheet = await client.read_sheet(EMAIL, "f1", "Q1")
    assert sheet.dates == {"due": "date"}

    await client.append_sheet_row(
        EMAIL,
        "f1",
        42,
        [SheetDate(46085, "date"), "", "", "x", 2],
        sheet.data_rows,
        "agentos-write",
        "hash",
        keep_formats=sheet.row_formats,
    )

    [read] = [r for r in sent if r.method == "GET"]
    assert "effectiveFormat.numberFormat" in parse_qs(urlsplit(read.path_url).query)["fields"][0]
    [post] = [r for r in sent if r.path_url == "/v4/spreadsheets/f1:batchUpdate"]
    append = json.loads(post.body)["requests"][0]["appendCells"]
    assert append["fields"] == "userEnteredValue,userEnteredFormat.numberFormat"
    values = append["rows"][0]["values"]
    assert values[0] == {
        "userEnteredValue": {"numberValue": 46085},
        "userEnteredFormat": {"numberFormat": {"type": "DATE", "pattern": "date"}},
    }
    assert values[3] == {"userEnteredValue": {"stringValue": "x"}}
    assert values[4] == {
        "userEnteredValue": {"numberValue": 2},
        "userEnteredFormat": {"numberFormat": money},
    }


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("=1+1", {"stringValue": "=1+1"}),
        (
            '=HYPERLINK("http://example.com","click")',
            {"stringValue": '=HYPERLINK("http://example.com","click")'},
        ),
        ("007", {"stringValue": "007"}),
        ("TRUE", {"stringValue": "TRUE"}),
        (42, {"numberValue": 42}),
    ],
    ids=["formula-text", "hyperlink-text", "leading-zero", "bool-text", "number"],
)
async def test_append_cells_send_text_literally_and_a_number_as_a_number(
    deployment_key, value, expected
):
    """Fails if a text cell is sent as anything but stringValue (a formula, a number or a
    boolean), or a JSON number as anything but numberValue: the cell must land as approved."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url == "/v4/spreadsheets/f1:batchUpdate":
            return reply(
                request,
                200,
                {
                    "replies": [
                        {},
                        {"createDeveloperMetadata": {"developerMetadata": {"metadataId": 7}}},
                    ]
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    await client.append_sheet_row(EMAIL, "f1", 42, [value], 2, "agentos-write", "hash")

    [post] = [
        r for r in sent if r.method == "POST" and r.path_url == "/v4/spreadsheets/f1:batchUpdate"
    ]
    requests = json.loads(post.body)["requests"]
    assert requests[0]["appendCells"]["rows"][0]["values"] == [{"userEnteredValue": expected}]


async def test_list_sheet_tabs_reads_only_the_titles_with_the_tenant_token(deployment_key):
    """Fails if the picker's tab read asks for the tabs' content, uses the deployment's
    token instead of the tenant's, or drops a tab title."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/v4/spreadsheets/f1"):
            return reply(
                request,
                200,
                {"sheets": [{"properties": {"title": "Q1"}}, {"properties": {"title": "Q2"}}]},
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    assert await client.list_sheet_tabs(EMAIL, "f1") == ["Q1", "Q2"]

    [get] = [r for r in sent if r.path_url.startswith("/v4/spreadsheets/f1")]
    assert get.headers["Authorization"] == "Bearer tenant-token"
    query = parse_qs(urlsplit(get.path_url).query)
    assert query["fields"] == ["sheets.properties.title"]
    assert "rowData" not in get.path_url


# --- the create-from-template write surface (D-49) ---------------------------------------


async def test_copy_sends_the_title_folder_and_marker_appproperty_in_one_request(deployment_key):
    """Fails if the copy does not POST the title, the destination folder and the marker
    appProperty in one files.copy with supportsAllDrives and the tenant's token, or does not
    return the new Doc's metadata."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/drive/v3/files/tpl1/copy"):
            return reply(
                request,
                200,
                {
                    "id": "new1",
                    "name": "Offer for Bob",
                    "mimeType": MIME_DOC,
                    "webViewLink": "https://drive/new1",
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    made = await client.copy_file(
        EMAIL, "tpl1", "folder1", "Offer for Bob", "agentos_write", "hash"
    )

    assert (made.id, made.name, made.web_view_link) == (
        "new1",
        "Offer for Bob",
        "https://drive/new1",
    )
    [post] = [
        r for r in sent if r.method == "POST" and r.path_url.startswith("/drive/v3/files/tpl1/copy")
    ]
    assert post.headers["Authorization"] == "Bearer tenant-token"
    assert "supportsAllDrives=true" in post.path_url
    assert json.loads(post.body) == {
        "name": "Offer for Bob",
        "parents": ["folder1"],
        "appProperties": {"agentos_write": "hash"},
    }


@pytest.mark.parametrize("found", [True, False], ids=["found", "not-found"])
async def test_app_property_search_lists_the_folder_drive_scoped(deployment_key, found):
    """Fails if the marker lookup does not search the destination folder for the appProperty
    key and value, drive-scoped with supportsAllDrives and includeItemsFromAllDrives and the
    tenant's token, or returns anything but the matching files (none when absent)."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/drive/v3/files"):
            if not found:
                return reply(request, 200, {"files": []})
            return reply(
                request,
                200,
                {
                    "files": [
                        {
                            "id": "new1",
                            "name": "Offer for Bob",
                            "mimeType": MIME_DOC,
                            "webViewLink": "https://drive/new1",
                        }
                    ]
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    matches = await client.search_app_properties(
        EMAIL, "folder1", "drive1", "agentos_write", "hash"
    )

    assert [m.id for m in matches] == (["new1"] if found else [])
    [get] = [r for r in sent if r.path_url.startswith("/drive/v3/files")]
    assert get.headers["Authorization"] == "Bearer tenant-token"
    query = parse_qs(urlsplit(get.path_url).query)
    assert query["corpora"] == ["drive"]
    assert query["driveId"] == ["drive1"]
    assert query["supportsAllDrives"] == ["true"]
    assert query["includeItemsFromAllDrives"] == ["true"]
    assert "'folder1' in parents" in query["q"][0]
    assert "appProperties has { key='agentos_write' and value='hash' }" in query["q"][0]


async def test_fill_sends_one_batchupdate_of_ordered_literal_replacements(deployment_key):
    """Fails if the fill is not one Docs batchUpdate applying the ordered replacement pairs
    case-sensitively and literally, in order, with the tenant's token."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url == "/v1/documents/new1:batchUpdate":
            return reply(request, 200, {"replies": [{}, {}, {}, {}]})
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    await client.fill_doc(
        EMAIL,
        "new1",
        [
            ("{{name}}", "sentinel-name"),
            ("{{ role }}", "sentinel-role"),
            ("sentinel-name", "Bob"),
            ("sentinel-role", "engineer"),
        ],
    )

    [post] = [
        r for r in sent if r.method == "POST" and r.path_url == "/v1/documents/new1:batchUpdate"
    ]
    assert post.headers["Authorization"] == "Bearer tenant-token"
    assert json.loads(post.body) == {
        "requests": [
            {
                "replaceAllText": {
                    "containsText": {"text": "{{name}}", "matchCase": True},
                    "replaceText": "sentinel-name",
                }
            },
            {
                "replaceAllText": {
                    "containsText": {"text": "{{ role }}", "matchCase": True},
                    "replaceText": "sentinel-role",
                }
            },
            {
                "replaceAllText": {
                    "containsText": {"text": "sentinel-name", "matchCase": True},
                    "replaceText": "Bob",
                }
            },
            {
                "replaceAllText": {
                    "containsText": {"text": "sentinel-role", "matchCase": True},
                    "replaceText": "engineer",
                }
            },
        ]
    }


async def test_read_template_text_returns_every_tab_segment_with_the_tenants_token(
    deployment_key,
):
    """Fails if the structural read leaves out a header, a footer, a footnote, a table cell
    or a child tab, or reads the Doc without the tenant's token and the tabs flag."""

    def para(text):
        return {"paragraph": {"elements": [{"textRun": {"content": text}}]}}

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/v1/documents/f1"):
            return reply(
                request,
                200,
                {
                    "tabs": [
                        {
                            "documentTab": {
                                "body": {
                                    "content": [
                                        para("Dear {{na"),
                                        {
                                            "table": {
                                                "tableRows": [
                                                    {
                                                        "tableCells": [
                                                            {"content": [para("{{role}}\n")]}
                                                        ]
                                                    }
                                                ]
                                            }
                                        },
                                    ]
                                },
                                "headers": {"h1": {"content": [para("Client {{client}}\n")]}},
                                "footers": {"f1": {"content": [para("Ref {{ref}}\n")]}},
                                "footnotes": {"n1": {"content": [para("See {{note}}\n")]}},
                            },
                            "childTabs": [
                                {"documentTab": {"body": {"content": [para("{{child}}\n")]}}}
                            ],
                        }
                    ]
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    text = await client.read_template_text(EMAIL, "f1")

    assert text == "Dear {{na\n{{role}}\nClient {{client}}\nRef {{ref}}\nSee {{note}}\n{{child}}"
    [get] = [r for r in sent if r.path_url.startswith("/v1/documents/f1")]
    assert get.headers["Authorization"] == "Bearer tenant-token"
    assert parse_qs(urlsplit(get.path_url).query)["includeTabsContent"] == ["true"]


async def test_read_doc_returns_the_revision_title_and_paragraphs(deployment_key):
    """Fails if documents.get does not return the revisionId, title and body paragraphs (each
    with its text, named style and UTF-16 indices) with the tenant's token, asking for the
    revisionId (D-50)."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/v1/documents/f1"):
            return reply(
                request,
                200,
                {
                    "documentId": "f1",
                    "title": "Guide",
                    "revisionId": "rev-1",
                    "body": {
                        "content": [
                            {
                                "startIndex": 0,
                                "endIndex": 7,
                                "paragraph": {
                                    "elements": [{"textRun": {"content": "Status\n"}}],
                                    "paragraphStyle": {"namedStyleType": "HEADING_1"},
                                },
                            },
                            {
                                "startIndex": 7,
                                "endIndex": 16,
                                "paragraph": {
                                    "elements": [{"textRun": {"content": "old line\n"}}],
                                    "paragraphStyle": {"namedStyleType": "NORMAL_TEXT"},
                                },
                            },
                        ]
                    },
                },
            )
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    doc = await client.read_doc(EMAIL, "f1")

    assert (doc.revision_id, doc.title) == ("rev-1", "Guide")
    assert [(p.text, p.style, p.start_index, p.end_index) for p in doc.paragraphs] == [
        ("Status\n", "HEADING_1", 0, 7),
        ("old line\n", "NORMAL_TEXT", 7, 16),
    ]
    [get] = [r for r in sent if r.method == "GET" and r.path_url.startswith("/v1/documents/f1")]
    assert get.headers["Authorization"] == "Bearer tenant-token"
    assert "revisionId" in get.path_url


async def test_read_doc_parses_marker_styles_horizontal_lines_and_tables(deployment_key):
    """Fails if documents.get is not read into bold and underlined lines (a link is not
    underline), a horizontal line (its own paragraph), a table's cells with their text ranges
    (a cell holding an image says so), and a non-text element as foreign — the shapes a section
    write locates its marker, lines and cells by (D-50)."""

    def run(text: str, **style) -> dict:
        return {"textRun": {"content": text, "textStyle": style}}

    def paragraph(start: int, end: int, *elements: dict) -> dict:
        return {"startIndex": start, "endIndex": end, "paragraph": {"elements": list(elements)}}

    cell = {
        "startIndex": 29,
        "endIndex": 33,
        "content": [paragraph(30, 33, run("Ab\n"))],
    }
    image_cell = {
        "startIndex": 33,
        "endIndex": 37,
        "content": [
            paragraph(
                34,
                37,
                {"startIndex": 34, "endIndex": 35, "inlineObjectElement": {}},
                run("\n"),
            )
        ],
    }
    content = [
        {"endIndex": 1, "sectionBreak": {}},
        paragraph(1, 8, run("Status", bold=True), run("\n")),
        paragraph(8, 12, run("Due\n", underline=True, bold=False)),
        paragraph(12, 20, run("See docs\n", underline=True, link={"url": "https://x.example"})),
        paragraph(20, 22, {"startIndex": 20, "endIndex": 21, "horizontalRule": {}}, run("\n")),
        {
            "startIndex": 22,
            "endIndex": 37,
            "table": {"tableRows": [{"tableCells": [cell, image_cell]}]},
        },
    ]

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url.startswith("/v1/documents/f1"):
            return reply(
                request,
                200,
                {"title": "Guide", "revisionId": "rev-1", "body": {"content": content}},
            )
        return reply(request, 404, {})

    client, _ = client_with(handler, deployment_key)
    doc = await client.read_doc(EMAIL, "f1")

    assert [(p.text, p.bold, p.underline, p.rule) for p in doc.paragraphs] == [
        ("Status\n", True, False, False),
        ("Due\n", False, True, False),
        ("See docs\n", False, False, False),
        ("\n", False, False, True),
    ]
    assert doc.foreign == ((0, 1, "a section break"),)
    [table] = doc.tables
    assert [[(c.text, c.start_index, c.end_index, c.why) for c in row] for row in table.rows] == [
        [("Ab", 30, 32, ""), ("", 34, 36, "an image")]
    ]


@pytest.mark.parametrize(
    "case",
    [
        "writes",
        "insert-only",
        "normalize",
        "two edits",
        "status mismatch",
        "reason-only mismatch",
        "message mismatch",
        "unrelated 400",
    ],
    ids=[
        "writes",
        "insert-only",
        "normalize",
        "two-edits",
        "status-mismatch",
        "reason-only",
        "message-only",
        "unrelated-400",
    ],
)
async def test_replace_sends_one_batchupdate_locked_to_the_read_revision(deployment_key, case):
    """Fails if the section replace is not one Docs batchUpdate carrying writeControl with the
    read revision and the tenant's token, inserting the new text first then deleting the
    shifted old range for each edit in the order given (insert-only when nothing is deleted,
    NORMAL_TEXT style, bullets, bold and underline cleared over the inserted range for an
    empty part), a 400 saying the revision moved — by
    status, reason or message alone — is not a revision_mismatch GoogleError, or another 400
    is (D-50)."""
    plans = {
        # A part: inserted text has bold and underline switched off, paragraph style kept.
        "writes": [DocEdit(7, "new line\n", 16, 25, 7, 16)],
        "insert-only": [DocEdit(7, "new line\n", 7, 7)],
        # An empty part: also NORMAL_TEXT with bullets cleared.
        "normalize": [DocEdit(7, "new line\n", 0, 0, 7, 16, True)],
        "status mismatch": [DocEdit(7, "new line\n", 16, 25)],
        "reason-only mismatch": [DocEdit(7, "new line\n", 16, 25)],
        "message mismatch": [DocEdit(7, "new line\n", 16, 25)],
        "unrelated 400": [DocEdit(7, "new line\n", 16, 25)],
        # A part after a table cell edit, last in the Doc first (a cell's text is replaced in
        # place: insert, then delete the shifted range).
        "two edits": [DocEdit(40, "Done.\n", 46, 52), DocEdit(20, "Pencils", 27, 31)],
    }
    expected_requests = {
        "writes": [
            {"insertText": {"location": {"index": 7}, "text": "new line\n"}},
            {"deleteContentRange": {"range": {"startIndex": 16, "endIndex": 25}}},
            {
                "updateTextStyle": {
                    "range": {"startIndex": 7, "endIndex": 16},
                    "textStyle": {"bold": False, "underline": False},
                    "fields": "bold,underline",
                }
            },
        ],
        "insert-only": [{"insertText": {"location": {"index": 7}, "text": "new line\n"}}],
        "two edits": [
            {"insertText": {"location": {"index": 40}, "text": "Done.\n"}},
            {"deleteContentRange": {"range": {"startIndex": 46, "endIndex": 52}}},
            {"insertText": {"location": {"index": 20}, "text": "Pencils"}},
            {"deleteContentRange": {"range": {"startIndex": 27, "endIndex": 31}}},
        ],
        "normalize": [
            {"insertText": {"location": {"index": 7}, "text": "new line\n"}},
            {
                "updateParagraphStyle": {
                    "range": {"startIndex": 7, "endIndex": 16},
                    "paragraphStyle": {"namedStyleType": "NORMAL_TEXT"},
                    "fields": "namedStyleType",
                }
            },
            {"deleteParagraphBullets": {"range": {"startIndex": 7, "endIndex": 16}}},
            {
                "updateTextStyle": {
                    "range": {"startIndex": 7, "endIndex": 16},
                    "textStyle": {"bold": False, "underline": False},
                    "fields": "bold,underline",
                }
            },
        ],
    }
    refused = {
        "status mismatch": "revision_mismatch",
        "reason-only mismatch": "revision_mismatch",
        "message mismatch": "revision_mismatch",
        "unrelated 400": "refused",
    }.get(case)
    messages = {
        "message mismatch": "The required revision ID 'rev-1' does not match the latest revision.",
        "unrelated 400": "Invalid requests[0].insertText: Index 7 must be less than the end.",
    }

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.path_url == "/v1/documents/f1:batchUpdate":
            if case == "status mismatch":
                return reply(
                    request,
                    400,
                    {
                        "error": {
                            "status": "FAILED_PRECONDITION",
                            "errors": [{"reason": "failedPrecondition"}],
                        }
                    },
                )
            if case == "reason-only mismatch":
                return reply(
                    request, 400, {"error": {"errors": [{"reason": "failedPrecondition"}]}}
                )
            if case in messages:
                error = {"status": "INVALID_ARGUMENT", "message": messages[case]}
                return reply(request, 400, {"error": error})
            return reply(request, 200, {"documentId": "f1", "replies": [{}, {}]})
        return reply(request, 404, {})

    client, sent = client_with(handler, deployment_key)
    if refused:
        with pytest.raises(GoogleError) as err:
            await client.replace_doc_section(EMAIL, "f1", "rev-1", plans[case])
        assert err.value.code == refused
    else:
        assert await client.replace_doc_section(EMAIL, "f1", "rev-1", plans[case]) == "f1"

    [post] = [
        r for r in sent if r.method == "POST" and r.path_url == "/v1/documents/f1:batchUpdate"
    ]
    assert post.headers["Authorization"] == "Bearer tenant-token"
    body = json.loads(post.body)
    assert body["writeControl"] == {"requiredRevisionId": "rev-1"}
    if not refused:
        assert body["requests"] == expected_requests[case]


SAVED = {"createdSuggestionIds": ["suggest.a"], "commentUpdateState": "ALL_SAVED"}


@pytest.mark.parametrize(
    ("answer", "ids_or_none"),
    [
        ({"suggestionResponses": [SAVED]}, ("suggest.a",)),
        (
            {
                "suggestionResponses": [
                    {"createdSuggestionIds": ["suggest.a"]},
                    {"updatedSummarySuggestionIds": ["suggest.a", "suggest.b"]},
                ]
            },
            ("suggest.a", "suggest.b"),
        ),
        (
            {
                "suggestionResponses": [
                    {
                        "createdSuggestionIds": ["suggest.a"],
                        "commentUpdateState": "ALL_FAILED_UNKNOWN_REASON",
                    }
                ]
            },
            None,
        ),
        ({"suggestionResponses": [{"commentUpdateState": "ALL_SAVED"}]}, None),
        ({"replies": [{}]}, None),
    ],
    ids=["saved", "created and updated", "comment failed", "no suggestion id", "no response"],
)
async def test_a_suggestion_is_done_only_when_google_saved_one(deployment_key, answer, ids_or_none):
    """Fails if a suggest batch counts as done when Google created no suggestion or did not save
    its comment (the text may commit while the suggestion fails), or a saved suggestion's IDs
    are not returned (D-54)."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        return reply(request, 200, {"documentId": "f1", **answer})

    client, _ = client_with(handler, deployment_key)
    if ids_or_none is None:
        with pytest.raises(GoogleError) as err:
            await client.suggest_doc_section(EMAIL, "f1", "rev-1", [DocEdit(7, "new\n", 16, 20)])
        assert (err.value.code, str(err.value)) == (
            "refused",
            "Google did not save the suggestion.",
        )
    else:
        got = await client.suggest_doc_section(EMAIL, "f1", "rev-1", [DocEdit(7, "new\n", 16, 20)])
        assert got == ids_or_none


async def test_a_suggestion_is_sent_in_suggest_mode_locked_to_the_read_revision(deployment_key):
    """Fails if the suggest batchUpdate is not locked to the read revision with writeMode
    SUGGEST (D-54)."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        return reply(request, 200, {"suggestionResponses": [SAVED]})

    client, sent = client_with(handler, deployment_key)

    await client.suggest_doc_section(EMAIL, "f1", "rev-1", [DocEdit(8, "new line\n", 17, 26)])

    [post] = [r for r in sent if r.method == "POST" and r.path_url.endswith(":batchUpdate")]
    assert json.loads(post.body)["writeControl"] == {
        "requiredRevisionId": "rev-1",
        "writeMode": "SUGGEST",
    }


async def test_several_edits_go_out_in_one_suggest_request_last_in_the_doc_first(deployment_key):
    """Fails if several suggested edits are sent apart, or in an order in which one edit moves
    the text the next one names."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        return reply(request, 200, {"suggestionResponses": [SAVED]})

    client, sent = client_with(handler, deployment_key)

    # First in the Doc first: the client must send last in the Doc first.
    edits = [DocEdit(5, "", 5, 9), DocEdit(26, "June", 23, 26)]
    await client.suggest_doc_section(EMAIL, "f1", "rev-1", edits)

    [post] = [r for r in sent if r.method == "POST" and r.path_url.endswith(":batchUpdate")]
    assert json.loads(post.body)["requests"] == [
        {"insertText": {"location": {"index": 26}, "text": "June"}},
        {"deleteContentRange": {"range": {"startIndex": 23, "endIndex": 26}}},
        {"deleteContentRange": {"range": {"startIndex": 5, "endIndex": 9}}},
    ]


def _text_run(start, text, **ids):
    return {"startIndex": start, "endIndex": start + len(text), "textRun": {"content": text, **ids}}


def _paragraph(start, runs, style="NORMAL_TEXT"):
    return {
        "startIndex": start,
        "endIndex": runs[-1]["endIndex"],
        "paragraph": {"paragraphStyle": {"namedStyleType": style}, "elements": runs},
    }


# The Doc "Status / old text / Other" with "old text" replaced by "new line", as Google's inline
# view shows the suggestion: the suggested text is in the body, so every index after it shifts.
REPLACED_VIEW = [
    _paragraph(1, [_text_run(1, "Status\n")], "HEADING_1"),
    _paragraph(8, [_text_run(8, "new line\n", suggestedInsertionIds=["s.1"])]),
    _paragraph(17, [_text_run(17, "old text\n", suggestedDeletionIds=["s.1"])]),
    _paragraph(26, [_text_run(26, "Other\n")], "HEADING_1"),
]
# The Doc "Status" (its last paragraph) after a suggestion inserted "\nHello" before its newline:
# the suggested newline ends the heading's paragraph and the original one ends the new one.
SPLIT_VIEW = [
    _paragraph(
        1,
        [_text_run(1, "Status"), _text_run(7, "\n", suggestedInsertionIds=["s.2"])],
        "HEADING_1",
    ),
    _paragraph(
        8,
        [_text_run(8, "Hello", suggestedInsertionIds=["s.2", "s.3"]), _text_run(13, "\n")],
        "HEADING_1",
    ),
]


@pytest.mark.parametrize(
    ("content", "suggestions", "view", "paragraphs", "insertions", "deletions"),
    [
        (
            REPLACED_VIEW,
            True,
            ["SUGGESTIONS_INLINE"],
            [("Status\n", 1, 8), ("old text\n", 8, 17), ("Other\n", 17, 23)],
            [(("s.1",), "new line\n", 8)],
            [(("s.1",), "old text\n", 8)],
        ),
        (
            SPLIT_VIEW,
            True,
            ["SUGGESTIONS_INLINE"],
            [("Status\n", 1, 8)],
            [(("s.2",), "\n", 7), (("s.2", "s.3"), "Hello", 7)],
            [],
        ),
        (
            REPLACED_VIEW,
            False,
            ["SUGGESTIONS_INLINE"],
            [("Status\n", 1, 8), ("old text\n", 8, 17), ("Other\n", 17, 23)],
            [(("s.1",), "new line\n", 8)],
            [(("s.1",), "old text\n", 8)],
        ),
    ],
    ids=["replaced text", "split by a suggested newline", "the replace's read"],
)
async def test_a_read_shows_the_doc_as_it_was_before_its_pending_suggestions(
    deployment_key, content, suggestions, view, paragraphs, insertions, deletions
):
    """Fails if a Doc read leaves the view to Google's default, shows suggested text as the
    Doc's own or shifts the indexes by it, loses a suggested newline's paragraph split, drops
    deleted text, or lists a run with two suggestion IDs twice (D-54)."""
    doc = {"revisionId": "rev-2", "title": "Guide", "body": {"content": content}}

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        return reply(request, 200, doc)

    client, sent = client_with(handler, deployment_key)

    read = await client.read_doc(EMAIL, "f1", suggestions=suggestions)

    [get] = [r for r in sent if r.method == "GET" and "/v1/documents/f1" in r.path_url]
    assert parse_qs(urlsplit(get.url).query).get("suggestionsViewMode") == view
    assert [(p.text, p.start_index, p.end_index) for p in read.paragraphs] == paragraphs
    assert [(i.ids, i.text, i.start_index) for i in read.insertions] == insertions
    assert [(d.ids, d.text, d.start_index) for d in read.deletions] == deletions


async def test_a_read_of_the_whole_doc_keeps_googles_indexes_and_counts_its_tabs(deployment_key):
    """Fails if the text around a chip, in a table cell or after a pending insertion is placed
    at an index that is not its own, or a second or nested tab is not counted."""
    cell = {
        "content": [_paragraph(18, [_text_run(18, "Paris\n")])],
        "startIndex": 17,
        "endIndex": 24,
    }
    content = [
        {"endIndex": 1, "sectionBreak": {}},
        _paragraph(
            1,
            [
                _text_run(1, "New ", suggestedInsertionIds=["s.1"]),
                _text_run(5, "By "),
                {"startIndex": 8, "endIndex": 9, "person": {}},
                _text_run(9, " now.\n"),
            ],
        ),
        {
            "startIndex": 15,
            "endIndex": 24,
            "table": {"tableRows": [{"startIndex": 16, "endIndex": 24, "tableCells": [cell]}]},
        },
        _paragraph(24, [_text_run(24, "End.\n")]),
    ]
    tab = {"tabProperties": {"tabId": "t.0"}, "documentTab": {"body": {"content": content}}}
    tab["childTabs"] = [{"tabProperties": {"tabId": "t.1"}}]
    doc = {
        "documentId": "f1",
        "revisionId": "rev-2",
        "title": "Guide",
        "tabs": [tab, {"tabProperties": {"tabId": "t.2"}}],
    }

    def handler(request):
        minted = _mint(request)
        return minted if minted is not None else reply(request, 200, doc)

    client, sent = client_with(handler, deployment_key)

    read = await client.read_doc(EMAIL, "f1", suggestions=True, count_tabs=True)

    [get] = [r for r in sent if r.method == "GET" and "/v1/documents/f1" in r.path_url]
    assert parse_qs(urlsplit(get.url).query)["includeTabsContent"] == ["true"]
    assert read.tabs == 3
    # Indexed as before the pending "New ", with one place kept for the chip.
    assert [tuple(segment) for segment in read.segments] == [
        (1, "By \ufffc now.\n", False),
        (14, "Paris\n", True),
        (20, "End.\n", False),
    ]


GUIDE = "guide-doc-0001"


def connector_on(doc: GoogleDoc, deployment_key, kind: str = "section") -> DriveConnector:
    """The Drive connector over the real client, answered by ``doc``; its Status section is
    granted, or the whole Doc."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if request.method == "POST":
            try:
                return reply(request, 200, doc.apply(json.loads(request.body)))
            except Refused as err:
                return reply(request, 400, {"error": {"message": str(err)}})
        if request.path_url.startswith("/v1/documents/"):
            return reply(request, 200, doc.get())
        return reply(request, 200, {"id": GUIDE, "name": "Guide", "mimeType": MIME_DOC})

    client, _ = client_with(handler, deployment_key)
    grant = (
        DriveGrant(GUIDE, "Guide", "section", doc_id=GUIDE, heading="Status", marker="HEADING_1")
        if kind == "section"
        else DriveGrant(GUIDE, "Guide", "file")
    )
    return DriveConnector(DriveReader(client, EMAIL), [grant])


async def write_section(conn: DriveConnector, tool: str, text: str) -> None:
    """The section's approved text drafted from the live Doc and written."""
    [grant] = conn.grants
    section = await conn.read_section(grant, text, suggest=tool == "suggest_edit")
    payload = {"heading": "Status", "text": text, "revision_id": section["revision_id"]}
    await conn.write(tool, GUIDE, payload, "idem", agent_name="IT helper")


LINE = [{"horizontalRule": {}}]
GRID = {"rows": [["Item", "Qty"], ["Pens", "2"]]}
OTHER = ["# Other", "* Keep this.", "The end."]


@pytest.mark.parametrize("tool", ["replace_section", "suggest_edit"])
@pytest.mark.parametrize("pending", [False, True], ids=["", "with a suggestion before it"])
@pytest.mark.parametrize(
    ("section", "after", "text", "written"),
    [
        (
            ["A long first paragraph here.", LINE, "Second."],
            OTHER,
            "Short.\n---",
            ["Short.", "---"],
        ),
        (
            ["First.", LINE, "A long second paragraph \U0001f600 here."],
            OTHER,
            "---\nNew.",
            ["---", "New."],
        ),
        (
            ["First.", LINE, "Between the lines.", LINE, "Third."],
            OTHER,
            "A new first.\n---\n---\nA new third.",
            ["A new first.", "---", "---", "A new third."],
        ),
        (
            ["First.", LINE, "Goes away.", "This too.", GRID, "Third."],
            OTHER,
            "New first.\n---\n| Item | Qty |\n| Pencils | |\nNew third.",
            ["New first.", "---", "", [["Item", "Qty"], ["Pencils", ""]], "New third."],
        ),
        (["First.", LINE, "The Doc's last line."], [], "New.\n---", ["New.", "---", ""]),
    ],
    ids=["after", "before", "between", "before a table", "at the Doc's end"],
)
async def test_a_part_emptied_beside_a_written_one_changes_nothing_outside_the_section(
    deployment_key, tool, pending, section, after, text, written
):
    """Fails if a section write that empties one part and writes another sends its edits in an
    order in which one moves the text a later one names."""
    note = [{"pending": "Very \U0001f600 new. "}, "Note."] if pending else ["Note."]
    doc = GoogleDoc("# Intro", note, "# Status", *section, *after)

    await write_section(connector_on(doc, deployment_key), tool, text)

    assert doc.lines() == ["# Intro", "Note.", "# Status", *written, *after]


PERSON = {"person": {}}


@pytest.mark.parametrize(
    ("blocks", "what"),
    [
        ([["Old by ", PERSON, "."]], "a person chip"),
        ([["Due ", {"dateElement": {}}]], "a date chip"),
        ([["See ", {"richLink": {}}]], "a link or file chip"),
        ([["Old.", {"pageBreak": {}}]], "a page break"),
        ([["Old.", {"columnBreak": {}}]], "a column break"),
        ([["So ", {"equation": {}}]], "an equation"),
        ([["Old.", {"footnoteReference": {}}]], "a footnote"),
        ([["Page ", {"autoText": {}}]], "a page number or other automatic text"),
        ([["Old ", {"inlineObjectElement": {}}]], "an image"),
        ([["Old ", {"addedByGoogleLater": {}}]], "something other than text"),
        (
            [["Old by ", {"person": {"suggestedInsertionIds": ["s.1"]}}, "."]],
            "a person chip",
        ),
        ([[PERSON], "Old.", [{"pageBreak": {}}]], "a person chip and a page break"),
        ([{"rows": [["Owner", ["", PERSON]]]}, "Old."], "a table cell with a person chip"),
        (["Stage: \ue907 now."], "something other than text"),
        ([{"rows": [["Stage", "\ue907"]]}], "a table cell with something other than text"),
    ],
    ids=[
        "person",
        "date",
        "link",
        "page break",
        "column break",
        "equation",
        "footnote",
        "automatic text",
        "image",
        "unknown kind",
        "a person someone suggests",
        "two kinds",
        "in a cell",
        "marked inside the text",
        "marked inside a cell's text",
    ],
)
async def test_a_section_holding_what_its_text_cannot_show_is_refused_by_name(
    deployment_key, blocks, what
):
    """Fails if a section holding something the card cannot show is read, drafted or written, so
    that a replace deletes it unseen, or the refusal does not say what it is and what to do."""
    doc = GoogleDoc("# Status", *blocks, "# Other")
    conn = connector_on(doc, deployment_key)
    payload = {"heading": "Status", "text": "New.", "revision_id": "rev-1"}

    refusals = []
    for attempt in (
        conn.read_section(conn.grants[0], "New."),
        conn.read_section(conn.grants[0], "New.", suggest=True),
        conn.write("replace_section", GUIDE, payload, "idem", agent_name="IT helper"),
        conn.write("suggest_edit", GUIDE, payload, "idem", agent_name="IT helper"),
    ):
        with pytest.raises(ConnectorError) as refused:
            await attempt
        refusals.append(str(refused.value))

    refusal = (
        "I can only replace a section made of text, lines and tables; "
        f"'Guide' has {what} under 'Status' that I can't edit. "
        "Ask the Doc's owner to move that out of the section."
    )
    assert refusals == [refusal] * 4
    assert doc.batches == []


async def test_an_image_floating_beside_a_section_paragraph_is_refused(deployment_key):
    """Fails if a replace deletes a paragraph together with the image that floats beside it."""
    doc = GoogleDoc("# Status", "Old.", "# Other")
    served = doc.get()
    served["body"]["content"][2]["paragraph"]["positionedObjectIds"] = ["kix.1"]
    doc.get = lambda: served
    conn = connector_on(doc, deployment_key)

    with pytest.raises(ConnectorError, match="'Guide' has an image under 'Status'"):
        await conn.read_section(conn.grants[0], "New.")


@pytest.mark.parametrize("tool", ["replace_section", "suggest_edit"])
@pytest.mark.parametrize("text", ["New one.\n---\nNew two.", "New one.\n---"])
async def test_what_sits_outside_the_section_does_not_change_its_write(deployment_key, tool, text):
    """Fails if a chip, a break or an equation before or after the section refuses the write,
    moves it or changes the lines it leaves."""
    equation = {"equation": {}}
    doc = GoogleDoc(
        ["By ", PERSON, " and ", {"person": {"suggestedInsertionIds": ["s.1"]}}, equation, "."],
        ["# Status", PERSON],
        "Old.",
        LINE,
        "Old two.",
        ["# ", PERSON, " is next"],
        ["Keep ", {"pageBreak": {}}],
    )

    await write_section(connector_on(doc, deployment_key), tool, text)

    assert doc.lines() == [
        "By <person> and <person><equation>.",
        "# Status<person>",
        *text.split("\n"),
        "# <person> is next",
        "Keep <pageBreak>",
    ]


JOINED = "\u200d"


@pytest.mark.parametrize(
    ("body", "find", "put", "after"),
    [
        (
            [["\U0001f600 By ", PERSON, " since May."], "End."],
            "since May",
            "since June",
            ["\U0001f600 By <person> since June.", "End."],
        ),
        (
            [["By ", PERSON, f"{JOINED}Sam."], "End."],
            "Sam",
            "Ada",
            [f"By <person>{JOINED}Ada.", "End."],
        ),
        ([["By ", PERSON, " since May."], "End."], "By  since", "By Ada since", None),
        (
            [["One ", {"person": {"suggestedInsertionIds": ["s.1"]}}, " two."], "End."],
            "One  two",
            "Three",
            None,
        ),
        (["Stage: \ue907 now.", "End."], "Stage: \ue907 now", "Stage: done", None),
        (
            [{"rows": [["Paris", "Rome"], [f"Oslo{JOINED}", "Bern"]]}, "End."],
            f"Oslo{JOINED}",
            "Riga",
            [[["Paris", "Rome"], ["Riga", "Bern"]], "End."],
        ),
        (
            ["First.", f"Second{JOINED}", "Third."],
            f"Second{JOINED}",
            "Other",
            ["First.", "Other", "Third."],
        ),
        (
            ["First.", "\u0301Second.", "End."],
            "Second",
            "Other",
            ["First.", "\u0301Other.", "End."],
        ),
    ],
    ids=[
        "beside a chip",
        "joined to a chip",
        "over a chip",
        "over a suggested chip",
        "over what Google marks inside the text",
        "a cell ending in a joiner",
        "a line ending in a joiner",
        "a line starting with a mark",
    ],
)
async def test_a_suggested_edit_stays_inside_its_own_line_cell_and_text(
    deployment_key, body, find, put, after
):
    """Fails if an edit deletes a chip beside it or lands in another line or cell, or one whose
    text spans a chip is drafted."""
    doc = GoogleDoc(*body)
    conn = connector_on(doc, deployment_key, "file")
    edits = [{"find": find, "replace": put}]

    if after is None:
        with pytest.raises(ConnectorError, match="Edit the text before and after it separately"):
            await conn.draft_doc_edits(GUIDE, edits)
        assert doc.batches == []
        return

    payload = await conn.draft_doc_edits(GUIDE, edits)
    await conn.write("suggest_doc_edit", GUIDE, payload, "idem", agent_name="IT helper")

    # What is taken out ends before the line break: the line and its cell stay.
    taken = [u.value for u in doc.units if u.deleted]
    assert "\n" not in taken
    assert doc.lines() == after


# --- the agent's own Google user (D-53) ------------------------------------------------

USER_EMAIL = "it-helper@acme.test"
USER_REFRESH = "1//refresh-token"


def user_client_with(handler, deployment_key, clock, *, oauth=True, stored=None):
    """A client whose Drive calls and the OAuth token endpoint share one mocked adapter.
    ``stored`` maps an agent user's address to its stored refresh token (a dict the test may
    change, as a disconnect does); any address missing from it has no connection."""
    adapter = MockAdapter(handler)
    drive_session = requests.Session()
    drive_session.mount("https://", adapter)
    client = RealGoogleAccounts(
        PROJECT,
        deployment_key,
        session=requests.Session(),  # never used: a user's token is not minted through IAM
        drive_session=drive_session,
        clock=clock,
        oauth_client_id="oauth-client" if oauth else None,
        oauth_client_secret="oauth-secret" if oauth else None,
    )
    tokens = {USER_EMAIL: USER_REFRESH} if stored is None else stored

    async def refresh_token_for(connector: str, email: str) -> str | None:
        return tokens.get(email)

    client.use_user_tokens(refresh_token_for)
    return client, adapter.sent


@pytest.mark.parametrize(
    "case",
    ["mints and caches", "sign-in lost", "no oauth client", "client rejected"],
    ids=["caches", "lost", "unset", "client-rejected"],
)
async def test_an_agent_users_token_is_traded_from_its_refresh_token_until_google_refuses_it(
    case, deployment_key
):
    """Fails if the user's access token is not traded at Google's token endpoint with its
    refresh token and the OAuth client, is traded again before it expires or not again after,
    a revoked sign-in (invalid_grant) is not a final reconnect_needed error, a rejected OAuth
    client (invalid_client) asks the admin to sign in again, or a process with no OAuth client
    asks the admin to sign in again instead of naming the deployment."""
    clock = Clock()
    clock.now = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)

    def handler(request):
        if request.url.startswith(TOKEN_URI):
            if case == "sign-in lost":
                return reply(request, 400, {"error": "invalid_grant"})
            if case == "client rejected":
                return reply(request, 401, {"error": "invalid_client"})
            return reply(request, 200, {"access_token": "user-access", "expires_in": 3600})
        return reply(request, 200, {"files": [], "drives": []})

    client, sent = user_client_with(handler, deployment_key, clock, oauth=case != "no oauth client")
    if case != "mints and caches":
        code, text = {
            "sign-in lost": (
                "reconnect_needed",
                (
                    "The agent's Google account needs to sign in again: an admin can do it on "
                    "Settings."
                ),
            ),
            "client rejected": (
                "oauth_client_rejected",
                (
                    "Google does not accept this deployment's sign-in client: ask whoever "
                    "runs it to check the Google sign-in setup."
                ),
            ),
            "no oauth client": (
                "not_configured",
                (
                    "Signing in as the agent's Google account is not set up on this deployment: "
                    "ask whoever runs it to set the Google sign-in."
                ),
            ),
        }[case]
        with pytest.raises(GoogleError) as err:
            await client.list_shared(USER_EMAIL)
        assert err.value.code == code and str(err.value) == text
        assert drive_errors.is_final(err.value) and not drive_errors.is_gone(err.value)
        return
    await client.list_shared(USER_EMAIL)
    clock.advance(minutes=58)
    await client.list_shared(USER_EMAIL)
    mints = [r for r in sent if r.url.startswith(TOKEN_URI)]
    assert len(mints) == 1
    assert parse_qs(mints[0].body) == {
        "grant_type": ["refresh_token"],
        "refresh_token": [USER_REFRESH],
        "client_id": ["oauth-client"],
        "client_secret": ["oauth-secret"],
        "scope": ["https://www.googleapis.com/auth/drive"],
    }
    clock.advance(minutes=2)
    await client.list_shared(USER_EMAIL)
    assert len([r for r in sent if r.url.startswith(TOKEN_URI)]) == 2


async def test_a_drive_read_for_an_agent_user_carries_the_users_token_not_an_iam_one(
    deployment_key,
):
    """Fails if a Drive read for an agent user sends a token minted through IAM instead of
    the one traded from the user's refresh token."""

    def handler(request):
        if request.url.startswith(TOKEN_URI):
            return reply(request, 200, {"access_token": "user-access", "expires_in": 3600})
        if request.path_url == MINT_PATH:
            return reply(request, 200, {"accessToken": "tenant-token", "expireTime": EXPIRES})
        return reply(request, 200, {"id": "f1", "name": "Doc", "mimeType": MIME_DOC, "parents": []})

    clock = Clock()
    clock.now = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    client, sent = user_client_with(handler, deployment_key, clock)
    await DriveReader(client, USER_EMAIL).get_file("f1")
    gets = [r for r in sent if r.path_url.startswith("/drive/v3/files/f1")]
    assert [r.headers["Authorization"] for r in gets] == ["Bearer user-access"]
    assert [r for r in sent if r.path_url == MINT_PATH] == []


@pytest.mark.parametrize("change", ["disconnect", "new sign-in"], ids=["disconnect", "new-sign-in"])
async def test_a_reader_built_before_a_change_of_connection_follows_it_on_its_next_call(
    change, deployment_key
):
    """Fails if a reader built before a disconnect still reads with the access token cached
    from the old sign-in (or falls through to impersonating a service account), or after a
    new sign-in still sends the token minted from the old refresh token."""

    def handler(request):
        if request.url.startswith(TOKEN_URI):
            refresh = parse_qs(request.body)["refresh_token"][0]
            return reply(request, 200, {"access_token": f"access-{refresh}", "expires_in": 3600})
        if request.path_url == MINT_PATH:
            return reply(request, 200, {"accessToken": "tenant-token", "expireTime": EXPIRES})
        return reply(request, 200, {"id": "f1", "name": "Doc", "mimeType": MIME_DOC, "parents": []})

    clock = Clock()
    clock.now = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    stored = {USER_EMAIL: USER_REFRESH}
    client, sent = user_client_with(handler, deployment_key, clock, stored=stored)
    reader = DriveReader(client, USER_EMAIL)
    await reader.get_file("f1")  # the access token is now cached
    if change == "disconnect":
        del stored[USER_EMAIL]
        with pytest.raises(GoogleError) as err:
            await reader.get_file("f1")
        assert err.value.code == "reconnect_needed"
    else:
        stored[USER_EMAIL] = "1//renewed"
        await reader.get_file("f1")
    gets = [r for r in sent if r.path_url.startswith("/drive/v3/files/f1")]
    expected = [f"Bearer access-{USER_REFRESH}"] + (
        [] if change == "disconnect" else ["Bearer access-1//renewed"]
    )
    assert [r.headers["Authorization"] for r in gets] == expected
    assert [r for r in sent if r.path_url == MINT_PATH] == []


async def test_two_tenants_agent_users_each_read_with_their_own_stored_token(deployment_key):
    """Fails if an address resolves to another tenant's refresh token, so one tenant's agent
    user reads Drive with the other's sign-in, through the real store, credentials and client."""
    keys = RefreshableKeyStore(
        {(TENANT, 1): secrets.token_bytes(32), (GLOBEX, 1): secrets.token_bytes(32)}
    )
    await keys.refresh()
    credentials = TenantCredentials(InMemoryCredentialStore(), keys)
    drive, addresses = InMemoryDriveConnectionStore(), InMemoryGoogleAddressStore()
    at = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    people = {TENANT: ("it-helper@acme.test", "1//acme"), GLOBEX: ("bot@globex.test", "1//globex")}
    for tenant, (email, refresh) in people.items():
        await drive.connect(tenant, email, at, kind=USER)
        await addresses.keep(tenant, [email])
        await credentials.store_with_current_key(tenant, GOOGLE_USER, refresh)

    def handler(request):
        if request.url.startswith(TOKEN_URI):
            refresh = parse_qs(request.body)["refresh_token"][0]
            return reply(request, 200, {"access_token": f"access-{refresh}", "expires_in": 3600})
        return reply(request, 200, {"id": "f1", "name": "Doc", "mimeType": MIME_DOC, "parents": []})

    clock = Clock()
    clock.now = at
    client, sent = user_client_with(handler, deployment_key, clock)
    client.use_user_tokens(
        user_refresh_tokens(addresses, google_services(drive, None), credentials)
    )
    for email, _ in people.values():
        await DriveReader(client, email).get_file("f1")
    gets = [r for r in sent if r.path_url.startswith("/drive/v3/files/f1")]
    assert [r.headers["Authorization"] for r in gets] == [
        "Bearer access-1//acme",
        "Bearer access-1//globex",
    ]


async def test_each_connector_calls_with_a_token_of_its_own_scopes_and_sign_in(deployment_key):
    """Fails if a calendar call is served the token cached for Drive (or the other way round),
    is minted with Drive's scopes, or trades the sign-in stored for the other connection."""
    keys = RefreshableKeyStore({(TENANT, 1): secrets.token_bytes(32)})
    await keys.refresh()
    credentials = TenantCredentials(InMemoryCredentialStore(), keys)
    drive, calendar = InMemoryDriveConnectionStore(), InMemoryCalendarConnectionStore()
    addresses = InMemoryGoogleAddressStore()
    clock = Clock()
    clock.now = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    for connections, kind in ((drive, GOOGLE_USER), (calendar, GOOGLE_CALENDAR_USER)):
        await connections.connect(TENANT, USER_EMAIL, clock.now, kind=USER)
        await credentials.store_with_current_key(TENANT, kind, f"1//{kind}")
    await addresses.keep(TENANT, [USER_EMAIL])
    asked: list[tuple[str, str]] = []

    def handler(request):
        if request.url.startswith(TOKEN_URI):
            form = parse_qs(request.body)
            asked.append((form["refresh_token"][0], form["scope"][0]))
            return reply(request, 200, {"access_token": f"t{len(asked)}", "expires_in": 3600})
        if request.path_url == MINT_PATH:
            asked.append(("minted", " ".join(json.loads(request.body)["scope"])))
            return reply(request, 200, {"accessToken": f"t{len(asked)}", "expireTime": EXPIRES})
        return reply(
            request, 200, {"id": "f1", "name": "Doc", "mimeType": "application/pdf", "items": []}
        )

    lookup = user_refresh_tokens(addresses, google_services(drive, calendar), credentials)
    drive_scope = "https://www.googleapis.com/auth/drive"
    calendar_scopes = (
        "https://www.googleapis.com/auth/calendar.events "
        "https://www.googleapis.com/auth/calendar.freebusy"
    )
    built_in, sent_built_in = client_with(handler, deployment_key, clock)
    user, sent_user = user_client_with(handler, deployment_key, clock)
    user.use_user_tokens(lookup)
    for client, sent, email, signs in (
        (built_in, sent_built_in, EMAIL, ("minted", "minted")),
        (user, sent_user, USER_EMAIL, ("1//google_user", "1//google_calendar_user")),
    ):
        asked.clear()
        for _ in range(2):  # the second round is served from the cache
            await client.get_file(email, "f1")
            await client.read_calendar(email, "team@acme.test")
        assert asked == [(signs[0], drive_scope), (signs[1], calendar_scopes)]
        used = [
            r.headers["Authorization"] for r in sent if r.url.startswith("https://www.googleapis")
        ]
        assert used == ["Bearer t1", "Bearer t2"] * 2


@pytest.mark.parametrize("outcome", ["revoked", "refused", "unreachable"])
async def test_a_refresh_token_is_revoked_at_googles_endpoint_and_a_failure_never_raises(
    outcome, deployment_key, caplog
):
    """Fails if revoking a sign-in does not post the token to Google's revoke endpoint, a
    refusal or a lost connection raises into the caller, or the token reaches the log."""

    def handler(request):
        if outcome == "unreachable":
            raise requests.ConnectionError("down")
        return reply(request, 200 if outcome == "revoked" else 400, {})

    client, sent = user_client_with(handler, deployment_key, Clock())
    with caplog.at_level("WARNING"):
        await client.revoke_user(USER_EMAIL, "1//secret-refresh")
    assert [(r.url, parse_qs(r.body)) for r in sent] == [
        (OAUTH_REVOKE_URL, {"token": ["1//secret-refresh"]})
    ]
    assert "1//secret-refresh" not in caplog.text
    assert bool(caplog.text) == (outcome != "revoked")


@pytest.mark.parametrize(
    "case",
    ["read", "write", "agent-user", "refused-again", "write-503", "account-gone"],
)
async def test_a_drive_token_google_refuses_is_replaced_once(case, deployment_key):
    """Fails if a cached token Google refuses is not replaced and the call run again, a
    write is accepted twice, a second refusal is tried a third time, a 503 write is sent
    again, or an account missing at mint is retried as if it could pass."""
    clock = Clock()
    clock.now = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    email = USER_EMAIL if case == "agent-user" else EMAIL
    minted: list[str] = []
    refused: set[str] = set()
    tried: list[str] = []
    accepted: list[str] = []

    def handler(request):
        if request.path_url == MINT_PATH or request.url.startswith(OAUTH_TOKEN_URL):
            if case == "account-gone":
                minted.append("none")
                return reply(request, 404, {"error": {"status": "NOT_FOUND"}})
            minted.append(f"token-{len(minted) + 1}")
            return reply(
                request,
                200,
                {
                    "accessToken": minted[-1],
                    "expireTime": EXPIRES,
                    "access_token": minted[-1],
                    "expires_in": 3600,
                },
            )
        token = request.headers["Authorization"].removeprefix("Bearer ")
        tried.append(token)
        if token in refused or case == "refused-again":
            return reply(request, 401, {"error": {"code": 401}})
        if request.method == "POST":
            if case == "write-503":
                return reply(request, 503, {})
            accepted.append(token)
            return reply(request, 200, {"id": "comment-1"})
        return reply(request, 200, {"id": "f1", "name": "Guide", "mimeType": MIME_DOC})

    if case == "agent-user":
        client, _sent = user_client_with(handler, deployment_key, clock)
    else:
        client, _sent = client_with(handler, deployment_key, clock=clock)

    if case in ("read", "write", "agent-user"):
        await client.get_file(email, "f1")  # caches token-1
        refused.add("token-1")  # the account was deleted and made again
        tried.clear()
        if case == "write":
            assert await client.create_comment(email, "f1", "hello") == "comment-1"
            assert accepted == ["token-2"]
        else:
            assert (await client.get_file(email, "f1")).name == "Guide"
        assert tried == ["token-1", "token-2"]
        return

    with pytest.raises(GoogleError) as err:
        if case == "write-503":
            await client.create_comment(email, "f1", "hello")
        else:
            await client.get_file(email, "f1")
    if case == "refused-again":
        assert err.value.status == 401
        assert tried == ["token-1", "token-2"]
    elif case == "write-503":
        assert err.value.status == 503
        assert tried == ["token-1"]
    else:
        assert err.value.status == 401 and drive_errors.is_final(err.value)
        assert minted == ["none"] and tried == []


async def test_a_doc_the_agent_can_only_view_says_to_share_it_with_more_access(deployment_key):
    """Fails if a Doc Google sends without a revisionId (the account is a viewer) reads as
    Google being unreachable instead of naming the missing access."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        return reply(request, 200, {"documentId": "f1", "title": "Guide", "body": {"content": []}})

    client, _ = client_with(handler, deployment_key)

    with pytest.raises(GoogleError) as err:
        await client.read_doc(EMAIL, "f1")

    assert str(err.value) == (
        f"The agent can only view this document. Ask its owner to share it with {EMAIL} as "
        "Editor (Commenter for suggestions only)."
    )


async def test_a_read_answered_in_another_suggestions_view_is_refused(deployment_key):
    """Fails if a Doc read Google answered in another view, whose indexes a write cannot use,
    is taken as read."""

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        doc = {"documentId": "f1", "revisionId": "rev-2", "title": "Guide", "body": {}}
        # Google returns only the fields the request names.
        if "suggestionsViewMode" in parse_qs(urlsplit(request.url).query)["fields"][0]:
            doc["suggestionsViewMode"] = "PREVIEW_WITHOUT_SUGGESTIONS"
        return reply(request, 200, doc)

    client, _ = client_with(handler, deployment_key)

    with pytest.raises(GoogleError) as err:
        await client.read_doc(EMAIL, "f1")

    assert err.value.code == "unavailable"


@pytest.mark.parametrize(
    ("refusal", "plain", "code", "reads", "retryable", "suggestions"),
    [
        ((403, "forbidden"), 200, "view_only", 2, False, True),
        ((404, None), 200, "view_only", 2, False, True),
        ((403, "forbidden"), 403, "permission_denied", 2, False, True),
        ((403, "forbidden"), 503, "unavailable", 2, True, True),
        ((403, "userRateLimitExceeded"), 200, "rate_limited", 1, True, True),
        ((403, "accessNotConfigured"), 200, "permission_denied", 1, False, True),
        ((403, "forbidden"), 200, "view_only", 2, False, False),
    ],
    ids=[
        "viewer",
        "viewer-404",
        "no-access",
        "plain-read-down",
        "quota",
        "api-disabled",
        "viewer-replacing",
    ],
)
async def test_a_refused_suggestions_view_is_view_only_only_when_a_plain_read_works(
    deployment_key, refusal, plain, code, reads, retryable, suggestions
):
    """Fails if a viewer's refused suggestions view reads as a missing file, a viewer is asked
    for Commenter before a replace, or a lost share, a quota wave or a disabled API reads as
    view-only."""
    status, reason = refusal

    def handler(request):
        minted = _mint(request)
        if minted is not None:
            return minted
        if "suggestionsViewMode" in request.url:
            errors = [{"reason": reason}] if reason else []
            return reply(request, status, {"error": {"errors": errors}})
        # A viewer's plain read carries no revisionId.
        return reply(request, plain, {"documentId": "f1", "body": {"content": []}})

    client, sent = client_with(handler, deployment_key)

    with pytest.raises(GoogleError) as err:
        await client.read_doc(EMAIL, "f1", suggestions=suggestions)

    assert err.value.code == code
    assert len([r for r in sent if "/v1/documents/f1" in r.url]) == reads
    entry = drive_errors.entry_for(err.value)
    assert entry.retryable is retryable
    assert (EMAIL in entry.text) is (code == "view_only")
    if code == "view_only":
        role = "Commenter or Editor." if suggestions else "Editor (Commenter for suggestions only)."
        assert entry.text.endswith(f"share it with {EMAIL} as {role}")
    assert drive_errors.is_gone(err.value) is (
        code == "permission_denied" and reason == "forbidden"
    )


# --- Google Calendar ------------------------------------------------------------------------

TEAM_CALENDAR = "team#1@group.calendar.google.com"
EVENTS_PATH = "/calendar/v3/calendars/team%231%40group.calendar.google.com/events"
FROM = datetime(2026, 12, 1, 9, 0, tzinfo=timezone(timedelta(hours=1)))
UNTIL = FROM + timedelta(hours=8)


def calendar_client(answers, deployment_key):
    """A client whose calendar requests get ``answers``, one after the other."""
    waiting = iter(answers)

    def handler(request):
        if request.path_url == MINT_PATH:
            return reply(request, 200, {"accessToken": "t", "expireTime": EXPIRES})
        status, body, *headers = next(waiting)
        response = reply(request, status, body)
        response.headers.update(*headers)
        return response

    client, sent = client_with(handler, deployment_key)
    return client, lambda: [r for r in sent if "/calendar/v3/" in r.url]


def raw_event(event_id: str, **more) -> dict:
    return {
        "id": event_id,
        "summary": f"Event {event_id}",
        "start": {"dateTime": "2026-12-01T10:00:00+01:00"},
        "end": {"dateTime": "2026-12-01T10:30:00+01:00"},
        "htmlLink": "https://calendar.google.com/event?eid=1",
    } | more


async def test_events_are_read_page_by_page_until_the_limit(deployment_key):
    """Fails if a page with nothing on it ends the list, the list
    goes over the limit, or a calendar's address is not quoted into the path."""
    head = {"timeZone": "Europe/Berlin", "accessRole": "reader"}
    days = {"start": {"date": "2026-12-01"}, "end": {"date": "2026-12-03"}}
    pages = [
        head | {"items": [], "nextPageToken": "p2"},
        head | {"items": [raw_event("a"), raw_event("b", **days)], "nextPageToken": "p3"},
        head | {"items": [raw_event("c", visibility="private")], "nextPageToken": "p4"},
    ]
    client, calls = calendar_client([(200, p) for p in pages], deployment_key)
    page = await client.list_events(EMAIL, TEAM_CALENDAR, FROM, UNTIL, 2)
    assert [e.id for e in page.events] == ["a", "b"] and page.more
    assert page.events[0].start == FROM + timedelta(hours=1) and not page.events[0].all_day
    assert page.events[1].all_day and page.time_zone == "Europe/Berlin"
    asked = [parse_qs(urlsplit(r.url).query) for r in calls()]
    assert [urlsplit(r.url).path for r in calls()] == [EVENTS_PATH] * 3
    assert [q.get("pageToken") for q in asked] == [None, ["p2"], ["p3"]]
    assert asked[0]["singleEvents"] == ["true"] and asked[0]["orderBy"] == ["startTime"]
    assert asked[0]["timeMin"] == ["2026-12-01T09:00:00+01:00"]
    assert asked[0]["timeMax"] == ["2026-12-01T17:00:00+01:00"]


@pytest.mark.parametrize(
    ("role", "more", "shown"),
    [
        ("reader", {}, "Event a"),
        ("reader", {"visibility": "private"}, "a private event"),
        ("reader", {"visibility": "confidential"}, "a private event"),
        ("freeBusyReader", {"summary": None}, "a private event"),
        ("reader", {"summary": None}, "(no title)"),
    ],
    ids=["open", "private", "confidential", "free and busy only", "no title"],
)
async def test_an_events_title_is_shown_only_when_the_agent_may_see_it(
    role, more, shown, deployment_key
):
    """Fails if a private event's title is shown, or one the agent can't see reads as missing."""
    body = {"timeZone": "UTC", "accessRole": role, "items": [raw_event("a", **more)]}
    client, _ = calendar_client([(200, body)], deployment_key)
    page = await client.list_events(EMAIL, TEAM_CALENDAR, FROM, UNTIL, 50)
    assert [e.shown_title for e in page.events] == [shown]


async def test_busy_times_ask_every_calendar_at_once(deployment_key):
    """Fails if the busy times of one asked calendar are left out, or read as another time."""
    busy = [{"start": "2026-12-01T09:00:00Z", "end": "2026-12-01T09:30:00Z"}]
    body = {"calendars": {TEAM_CALENDAR: {"busy": busy}, "b@acme.test": {"busy": busy}}}
    client, calls = calendar_client([(200, body)], deployment_key)
    found = await client.busy_times(EMAIL, [TEAM_CALENDAR, "b@acme.test"], FROM, UNTIL)
    assert [(b.start, b.end) for b in found] == [
        (FROM + timedelta(hours=1), FROM + timedelta(hours=1, minutes=30))
    ] * 2
    [request] = calls()
    assert (request.method, urlsplit(request.url).path) == ("POST", "/calendar/v3/freeBusy")
    assert json.loads(request.body) == {
        "timeMin": "2026-12-01T09:00:00+01:00",
        "timeMax": "2026-12-01T17:00:00+01:00",
        "items": [{"id": TEAM_CALENDAR}, {"id": "b@acme.test"}],
    }


@pytest.mark.parametrize(
    ("answer", "status"),
    [
        ({TEAM_CALENDAR: {"errors": [{"reason": "notFound"}], "busy": []}}, 404),
        ({TEAM_CALENDAR: {"errors": [{"reason": "rateLimitExceeded"}], "busy": []}}, 429),
        ({TEAM_CALENDAR: {"errors": [{"reason": "internalError"}]}}, 503),
        ({}, None),
        ({TEAM_CALENDAR: {}}, None),
    ],
    ids=["not shared", "too many", "Google's fault", "left out", "no busy list"],
)
async def test_a_free_busy_answer_with_an_error_inside_is_never_free(
    answer, status, deployment_key
):
    """Fails if a calendar Google could not read, in an answer that is itself 200, reads as free."""
    client, _ = calendar_client([(200, {"calendars": answer})], deployment_key)
    with pytest.raises(CalendarError) as raised:
        await client.busy_times(EMAIL, [TEAM_CALENDAR], FROM, UNTIL)
    assert raised.value.status == status


NEW_EVENT = NewEvent(
    "abc123",
    "Team lunch",
    FROM,
    UNTIL,
    "Europe/Berlin",
    "the-key",
    "Canteen",
    "Bring cake",
    ("dana@other.test",),
)


async def move_calendar_event(client):
    where = (EMAIL, TEAM_CALENDAR, "abc123")
    return await client.move_event(
        *where, '"7"', FROM, UNTIL, "Europe/Berlin", "the-key", notify=True
    )


CALENDAR_CALLS = {
    "insert_event": lambda c: c.insert_event(EMAIL, TEAM_CALENDAR, NEW_EVENT),
    "move_event": move_calendar_event,
    "read_calendar": lambda c: c.read_calendar(EMAIL, TEAM_CALENDAR),
    "list_events": lambda c: c.list_events(EMAIL, TEAM_CALENDAR, FROM, UNTIL, 50),
    "busy_times": lambda c: c.busy_times(EMAIL, [TEAM_CALENDAR], FROM, UNTIL),
    "check_calendar_access": lambda c: c.check_calendar_access(EMAIL),
}


@pytest.mark.parametrize("call", CALENDAR_CALLS.values(), ids=CALENDAR_CALLS)
@pytest.mark.parametrize(
    ("status", "reason", "gone", "final", "cause"),
    [
        (401, "authError", False, True, SIGN_IN_LOST),
        (403, "forbidden", True, True, ITEM),
        (403, "accessNotConfigured", False, True, DEPLOYMENT_SETUP),
        (403, "rateLimitExceeded", False, False, TRANSIENT),
        (404, "notFound", True, True, ITEM),
        (410, "deleted", True, True, ITEM),
        (429, "rateLimitExceeded", False, False, TRANSIENT),
        (503, "backendError", False, False, TRANSIENT),
    ],
)
async def test_each_calendar_refusal_is_a_calendar_error_told_apart(
    call, status, reason, gone, final, cause, deployment_key
):
    """Fails if a refusal is described as a Drive file's, one calendar's trouble breaks the
    connection, or one that passes on its own ends the call for good."""
    body = {"error": {"code": status, "errors": [{"reason": reason}], "message": "team secret"}}
    client, _ = calendar_client([(status, body, {"Retry-After": "7"})] * 3, deployment_key)
    with pytest.raises(CalendarError) as raised:
        await call(client)
    err = raised.value
    assert (calendar_errors.is_gone(err), calendar_errors.is_final(err)) == (gone, final)
    assert calendar_errors.classify(err) == cause
    assert "Drive" not in str(err) and "secret" not in str(err)
    if status == 429:
        assert calendar_errors.retry_failure(err).next_retry_delay == timedelta(seconds=7)


MADE = raw_event(
    "abc123",
    attendees=[{"email": "dana@other.test"}],
    organizer={"self": True},
    extendedProperties={"private": {"agentosTask": "the-key"}},
)


async def test_a_new_event_is_sent_whole_under_its_own_id(deployment_key):
    """Fails if an event is created without its ID or key, at another time, or its guests are
    left out or not told."""
    client, calls = calendar_client([(200, MADE)], deployment_key)
    made = await client.insert_event(EMAIL, TEAM_CALENDAR, NEW_EVENT)
    [sent] = calls()
    assert (sent.method, urlsplit(sent.url).path) == ("POST", EVENTS_PATH)
    assert parse_qs(urlsplit(sent.url).query)["sendUpdates"] == ["all"]
    assert json.loads(sent.body) == {
        "id": "abc123",
        "summary": "Team lunch",
        "start": {"dateTime": "2026-12-01T09:00:00+01:00", "timeZone": "Europe/Berlin"},
        "end": {"dateTime": "2026-12-01T17:00:00+01:00", "timeZone": "Europe/Berlin"},
        "location": "Canteen",
        "description": "Bring cake",
        "attendees": [{"email": "dana@other.test"}],
        "extendedProperties": {"private": {"agentosTask": "the-key"}},
    }
    assert (made.id, made.task_key, made.guests) == ("abc123", "the-key", ("dana@other.test",))


async def test_a_move_changes_the_times_only_while_the_event_is_as_approved(deployment_key):
    """Fails if a move is sent without the version it was approved on, or changes more than the
    times and our key."""
    client, calls = calendar_client([(200, MADE)], deployment_key)
    await move_calendar_event(client)
    [sent] = calls()
    assert (sent.method, urlsplit(sent.url).path) == ("PATCH", f"{EVENTS_PATH}/abc123")
    assert sent.headers["If-Match"] == '"7"'
    assert parse_qs(urlsplit(sent.url).query)["sendUpdates"] == ["all"]
    assert set(json.loads(sent.body)) == {"start", "end", "extendedProperties"}


GONE = {"id": "abc123", "status": "cancelled"}


@pytest.mark.parametrize(
    ("answer", "found"),
    [
        ((404, {}), None),
        ((410, {}), DeletedEvent("abc123")),
        ((200, GONE), DeletedEvent("abc123")),
        (
            (200, GONE | {"extendedProperties": MADE["extendedProperties"]}),
            DeletedEvent("abc123", "the-key"),
        ),
    ],
    ids=["never there", "gone", "cancelled", "cancelled, ours"],
)
async def test_a_deleted_event_is_told_from_one_that_never_was(answer, found, deployment_key):
    """Fails if a deleted event reads as one that is there or never was: a retry would then make
    it again."""
    client, _ = calendar_client([answer], deployment_key)
    assert await client.get_event(EMAIL, TEAM_CALENDAR, "abc123") == found


@pytest.mark.parametrize(
    ("more", "expected"),
    [
        ({}, (False, False, True)),
        ({"recurrence": ["RRULE:FREQ=WEEKLY"]}, (True, False, True)),
        ({"attendeesOmitted": True}, (False, True, True)),
        ({"attendees": [{"displayName": "Hidden"}]}, (False, True, True)),
        ({"organizer": {"email": "boss@acme.test"}}, (False, False, False)),
        ({"organizer": {}, "guestsCanModify": True}, (False, False, True)),
    ],
    ids=["ours", "series", "guests left out", "guest without address", "theirs", "open to guests"],
)
async def test_what_forbids_a_move_is_read_from_the_event(more, expected, deployment_key):
    """Fails if a whole series, an event with guests Google does not name, or somebody else's
    event looks like one the agent may move."""
    client, _ = calendar_client([(200, MADE | more)], deployment_key)
    event = await client.get_event(EMAIL, TEAM_CALENDAR, "abc123")
    assert (event.series, event.guests_hidden, event.movable) == expected


@pytest.mark.parametrize(
    ("kind", "answers", "requests"),
    [
        ("create_event", [(409, {}), (200, MADE)], ["POST", "GET"]),
        ("move_event", [(412, {}), (200, MADE)], ["PATCH", "GET"]),
    ],
)
async def test_a_change_google_says_is_there_already_is_looked_up_and_not_repeated(
    kind, answers, requests, deployment_key
):
    """Fails if Google's 409 or 412 about our own earlier change sends it again or ends as a
    failure."""
    client, calls = calendar_client(answers, deployment_key)

    async def account():
        return EMAIL

    grant = CalendarGrant(TEAM_CALENDAR, "Team", "Europe/Berlin")
    draft = {
        "calendar_id": TEAM_CALENDAR,
        "account": EMAIL,
        "event_id": "abc123",
        "time_zone": "Europe/Berlin",
        "start": FROM.isoformat(),
        "end": UNTIL.isoformat(),
        "title": "Team lunch",
        "place": "",
        "description": "",
        "guests": [],
        "etag": '"7"',
    }
    connector = CalendarConnector(client, account, [grant])
    made = await connector.write_event(kind, draft, "the-key", FROM - timedelta(days=1))
    assert (made.event_id, made.deleted) == ("abc123", False)
    assert [r.method for r in calls()] == requests


# --- decks and forms ----------------------------------------------------------------------


def api_client(answers, deployment_key):
    """A client whose API calls get ``answers`` in order, the last one again and again, and the
    calls it made."""
    rest = list(answers)

    def handler(request):
        if (minted := _mint(request)) is not None:
            return minted
        status, body = rest.pop(0) if len(rest) > 1 else rest[0]
        return reply(request, status, body)

    client, sent = client_with(handler, deployment_key)
    return client, lambda: [r for r in sent if not r.url.startswith(TOKEN_URI) and not _mint(r)]


def text_body(*pieces) -> dict:
    return {"textElements": [{"paragraphMarker": {}}, *pieces]}


def run_of(text: str) -> dict:
    return {"textRun": {"content": text}}


def box(element_id: str, text: str) -> dict:
    return {"objectId": element_id, "shape": {"text": text_body(run_of(text))}}


DECK_PATH = "/v1/presentations/deck1"
DECK_SLIDES = [
    {
        "objectId": "p1",
        "pageElements": [
            {"objectId": "i1", "shape": {"text": text_body(run_of("Launch "), run_of("plan\n"))}},
            {"objectId": "i2", "image": {}},
            {"objectId": "i3", "shape": {}},
        ],
    },
    {
        "objectId": "p2",
        "pageElements": [
            {"objectId": "g1", "elementGroup": {"children": [box("i4", "Inside\n")]}},
            {
                "objectId": "t1",
                "table": {
                    "tableRows": [
                        {"tableCells": [{"text": text_body(run_of("A\n"))}, {}]},
                        {"tableCells": [{}, {"text": text_body(run_of("D\n"))}]},
                    ]
                },
            },
            {
                "objectId": "i5",
                "shape": {
                    "text": text_body({"autoText": {"type": "SLIDE_NUMBER"}}, run_of(" of 2\n"))
                },
            },
        ],
    },
]


async def test_a_deck_read_returns_the_revision_and_every_text_by_its_element(deployment_key):
    """Fails if a text in a group, a table cell or beside a slide number is missing or joined to
    another's, or a deck that names no revision is not said to be view-only."""
    body = {"presentationId": "deck1", "revisionId": "rev-1", "slides": DECK_SLIDES}
    view_only = {k: v for k, v in body.items() if k != "revisionId"}
    client, calls = api_client([(200, body), (200, view_only)], deployment_key)

    deck = await client.read_deck(EMAIL, "deck1")
    with pytest.raises(GoogleError) as refused:
        await client.read_deck(EMAIL, "deck1")

    assert deck.revision_id == "rev-1"
    assert [(s.id, [(e.id, e.text) for e in s.elements]) for s in deck.slides] == [
        ("p1", [("i1", "Launch plan\n")]),
        ("p2", [("i4", "Inside\n"), ("t1/0/0", "A\n"), ("t1/1/1", "D\n"), ("i5", "\ufffc of 2\n")]),
    ]
    assert f"share it with {EMAIL} as Editor" in str(refused.value)
    assert urlsplit(calls()[0].url).path == DECK_PATH
    assert calls()[0].headers["Authorization"] == "Bearer tenant-token"


@pytest.mark.parametrize(
    ("replies", "changed"),
    [
        ([{"replaceAllText": {"occurrencesChanged": 1}}], 1),
        ([{"replaceAllText": {}}], 0),
        ([{}], 0),
    ],
)
async def test_a_slide_change_is_one_replacement_locked_to_the_slide_and_the_revision(
    deployment_key, replies, changed
):
    """Fails if a change can reach another slide or a deck that moved, matches another case, or
    does not say how many places Google changed."""
    client, calls = api_client([(200, {"replies": replies})], deployment_key)

    assert (
        await client.replace_slide_text(EMAIL, "deck1", "rev-1", "p2", "1 May", "8 May") == changed
    )

    [call] = calls()
    assert (call.method, call.path_url) == ("POST", f"{DECK_PATH}:batchUpdate")
    assert json.loads(call.body) == {
        "requests": [
            {
                "replaceAllText": {
                    "containsText": {"text": "1 May", "matchCase": True},
                    "replaceText": "8 May",
                    "pageObjectIds": ["p2"],
                }
            }
        ],
        "writeControl": {"requiredRevisionId": "rev-1"},
    }


async def test_a_deck_template_is_read_and_filled_where_slides_serves_it(deployment_key):
    """Fails if a blank in a slide, its notes, a layout, a master or word art is missed, or a deck
    is read or filled as a Doc."""
    art = {"objectId": "w1", "wordArt": {"renderedText": "{{art}}"}}
    notes = {"notesPage": {"pageElements": [box("n1", "{{note}}\n")]}}
    body = {
        "slides": [{"objectId": "p1", "pageElements": [box("i1", "{{name}}\n"), art]}],
        "layouts": [{"objectId": "l1", "pageElements": [box("i2", "{{layout}}\n")]}],
        "masters": [{"objectId": "m1", "pageElements": [box("i3", "{{master}}\n")]}],
    }
    body["slides"][0]["slideProperties"] = notes
    client, calls = api_client([(200, body), (200, {"replies": [{}]})], deployment_key)

    text = await client.read_template_text(EMAIL, "deck1", "slides")
    await client.fill_doc(EMAIL, "deck1", [("{{name}}", "Bob")], "slides")

    names = ("name", "art", "note", "layout", "master")
    assert [n for n in names if f"{{{{{n}}}}}" not in text] == []
    assert [urlsplit(c.url).path for c in calls()] == [DECK_PATH, f"{DECK_PATH}:batchUpdate"]
    assert all(c.url.startswith("https://slides.googleapis.com/") for c in calls())
    # Whole pages: a narrower field mask would leave out the speaker notes.
    assert parse_qs(urlsplit(calls()[0].url).query) == {"fields": ["slides,layouts,masters"]}


FORM_BODY = {
    "formId": "form1",
    "info": {"title": "Survey", "documentTitle": "Survey file"},
    "items": [
        {"title": "Your team?", "questionItem": {"question": {"questionId": "q1"}}},
        {"title": "A picture", "imageItem": {}},
        {
            "title": "How good?",
            "questionGroupItem": {
                "questions": [
                    {"questionId": "q2", "rowQuestion": {"title": "Food"}},
                    {"questionId": "q3", "rowQuestion": {"title": "Room"}},
                ]
            },
        },
        {"title": "Your CV", "questionItem": {"question": {"questionId": "q4"}}},
    ],
}


async def test_a_form_and_its_answers_are_read_through_every_page(deployment_key):
    """Fails if a page of answers is left out, 'since' is not Google's filter in UTC, a grid loses
    its rows, or an upload or a collected address is missing."""
    first = {
        "responseId": "r1",
        "createTime": "2026-12-01T08:00:00Z",
        "lastSubmittedTime": "2026-12-01T09:00:00.123456Z",
        "respondentEmail": "dana@acme.test",
        "answers": {
            "q1": {"textAnswers": {"answers": [{"value": "IT"}, {"value": "HR"}]}},
            "q4": {"fileUploadAnswers": {"answers": [{"fileId": "secret", "fileName": "cv.pdf"}]}},
        },
    }
    second = {"responseId": "r2", "createTime": "2026-12-02T08:00:00Z"}
    pages = [{"responses": [first], "nextPageToken": "p2"}, {"responses": [second]}]
    client, calls = api_client([(200, FORM_BODY), *((200, p) for p in pages)], deployment_key)
    since = datetime(2026, 12, 1, 1, tzinfo=timezone(timedelta(hours=1)))

    form = await client.read_form(EMAIL, "form1")
    answers, complete = await client.list_form_answers(EMAIL, "form1", since, 5000)

    assert (form.title, form.questions) == (
        "Survey",
        {"q1": "Your team?", "q2": "How good?: Food", "q3": "How good?: Room", "q4": "Your CV"},
    )
    assert complete and [a.id for a in answers] == ["r1", "r2"]
    assert answers[0].values == {"q1": ("IT", "HR"), "q4": ("cv.pdf",)}
    assert answers[0].email == "dana@acme.test" and answers[0].sent_at.hour == 9
    asked = [parse_qs(urlsplit(c.url).query) for c in calls()[1:]]
    assert {urlsplit(c.url).path for c in calls()[1:]} == {"/v1/forms/form1/responses"}
    assert [q["filter"] for q in asked] == [["timestamp >= 2026-12-01T00:00:00Z"]] * 2
    assert [q.get("pageToken") for q in asked] == [None, ["p2"]]


async def test_reading_answers_stops_at_the_most_asked_for_and_says_so(deployment_key):
    """Fails if a form with more answers than may be read is read on, or passes as complete."""
    answer = {"responseId": "r", "createTime": "2026-12-01T08:00:00Z"}
    page = {"responses": [answer, answer], "nextPageToken": "more"}
    client, calls = api_client([(200, page)], deployment_key)

    answers, complete = await client.list_form_answers(EMAIL, "form1", None, 4)

    assert (len(answers), complete, len(calls())) == (4, False, 2)


async def test_a_look_at_a_form_reads_ids_and_times_through_every_page(deployment_key):
    """Fails if answers after the first page are missed, Google is asked for what people wrote, or
    an answer that was sent again shows the time it was first sent."""
    sent_again = {
        "responseId": "r1",
        "createTime": "2026-12-01T08:00:00Z",
        "lastSubmittedTime": "2026-12-01T09:00:00.123456Z",
    }
    pages = [
        {"responses": [sent_again], "nextPageToken": "p2"},
        {"nextPageToken": "p3"},
        {"responses": [{"responseId": "r2", "createTime": "2026-12-02T08:00:00Z"}]},
    ]
    client, calls = api_client([(200, p) for p in pages], deployment_key)
    since = datetime(2026, 12, 1, 0, 0, 30, 999, tzinfo=UTC)

    found = await client.list_answer_times(EMAIL, "form1", since)

    assert found == {
        "r1": datetime(2026, 12, 1, 9, 0, 0, 123456, tzinfo=UTC),
        "r2": datetime(2026, 12, 2, 8, tzinfo=UTC),
    }
    asked = [parse_qs(urlsplit(c.url).query) for c in calls()]
    assert [q.get("pageToken") for q in asked] == [None, ["p2"], ["p3"]]
    for query in asked:
        assert query["filter"] == ["timestamp >= 2026-12-01T00:00:30Z"]
        assert query["fields"] == [
            "responses(responseId,createTime,lastSubmittedTime),nextPageToken"
        ]


async def test_one_answer_is_read_by_its_id(deployment_key):
    """Fails if a run reads another answer than its own, or loses what was answered."""
    body = {
        "responseId": "r/1",
        "createTime": "2026-12-01T08:00:00Z",
        "answers": {"q1": {"textAnswers": {"answers": [{"value": "IT"}]}}},
    }
    client, calls = api_client([(200, body)], deployment_key)

    answer = await client.read_form_answer(EMAIL, "form1", "r/1")

    assert (answer.id, answer.values) == ("r/1", {"q1": ("IT",)})
    [call] = calls()
    assert (call.method, urlsplit(call.url).path) == ("GET", "/v1/forms/form1/responses/r%2F1")


NEW_CALLS = {
    "read_deck": ("deck1",),
    "replace_slide_text": ("deck1", "rev-1", "p1", "old", "new"),
    "read_form": ("form1",),
    "list_form_answers": ("form1", None, 50),
    "list_answer_times": ("form1", datetime(2026, 12, 1, tzinfo=UTC)),
    "read_form_answer": ("form1", "r1"),
}


@pytest.mark.parametrize("call", NEW_CALLS)
@pytest.mark.parametrize(
    ("status", "reason", "gone", "final", "cause"),
    [
        (400, None, False, True, ITEM),
        (401, None, False, True, SIGN_IN_LOST),
        (403, None, True, True, ITEM),
        (403, "SERVICE_DISABLED", False, True, ITEM),
        (404, None, True, True, ITEM),
        (429, None, False, False, TRANSIENT),
        (503, None, False, False, TRANSIENT),
    ],
)
async def test_each_deck_and_form_refusal_is_told_apart(
    call, status, reason, gone, final, cause, deployment_key
):
    """Fails if a refusal that can pass is final, one file's trouble or an API that is switched
    off breaks the whole Drive connection, or the latter does not name the deployment."""
    details = [{"reason": reason}] if reason else []
    client, _ = api_client([(status, {"error": {"details": details}})], deployment_key)

    with pytest.raises(GoogleError) as err:
        await getattr(client, call)(EMAIL, *NEW_CALLS[call])

    assert err.value.status == status
    assert drive_errors.is_gone(err.value) is gone
    assert drive_errors.is_final(err.value) is final
    assert drive_errors.classify(err.value) == cause
    if reason:
        shown = drive_errors.entry_for(err.value).text
        assert "This deployment's Google setup is not working" in shown
