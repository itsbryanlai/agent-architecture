"""Notion connector.

The agent acts with its own access, never the asker's: every call uses the
tenant's single Notion integration token. A call that names a database (a
search, a create) is checked against the agent's grants (the database IDs it
was given) *before* anything is sent to Notion; outside the grants it raises
``GrantDenied`` and no request goes out. A call that names a page by link or
ID cannot be checked first, because Notion tells a page's database only when
the page is fetched. It is fetched, its database is checked, and a page that
is missing, not shared with the integration or not in a granted database all
raise the same ``UnknownItem``, so the answer never reveals whether an
ungranted page exists. Activities turn ``ConnectorError``s into non-retryable
failures.

Requester-scoped reads ("my items") take the requester's email from the
runtime, which got it from Slack. The LLM never supplies it.

Notion has no idempotency key, so a write is made findable instead: every item
the agent creates carries its key in a hidden text property, and every comment
ends with a reference derived from its key. The connector offers the pieces
(``find_item``, ``create_item``, ``find_comment``, ``create_comment``);
``read``, ``find_write`` and ``write`` dispatch the manifest's tool names and
write kinds onto them, the one interface the runtime calls
(``agentos.connectors.base``). The write activities in ``agentos.activities``
order find and write, behind a lease in Postgres, so that one attempt at a time
writes and a retry finds what an earlier attempt made. Notion's search can lag
behind a write by seconds, which is why the lease and the result stored under
it, not the search alone, carry the guarantee.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import re
import time
import uuid
from collections.abc import Callable
from contextlib import AbstractContextManager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

from agentos.config import ConfigError, Grants, NotionDatabaseGrant, NotionPageGrant
from agentos.connectors import notion_errors
from agentos.connectors.base import ConnectorError, GrantDenied, UnknownItem, UnknownRequester
from agentos.connectors.manifest import MANIFEST_DIR, Manifest, load_manifest
from agentos.connectors.notion_limiter import NotionLimiter, bulk_priority
from agentos.models import NOTION_TEXT_MAX, SIGNATURE_NAME_MAX, NotionItem
from agentos.untrusted import escape_attribute

if TYPE_CHECKING:
    import httpx

LLM_TOOLS = ("search_items", "my_items", "create_item", "add_comment")


# Items a read tool returns to the model, at most.
MAX_LISTED_ITEMS = 20


def _format_items(items: list[NotionItem]) -> str:
    if not items:
        return "No matching items."
    # Titles and statuses are text people wrote in Notion: untrusted data, wrapped and
    # escaped the way knowledge passages are, one line per item.
    lines = [
        f'<item url="{escape_attribute(i.url)}" status="{escape_attribute(i.status or "none")}">'
        f"{escape_attribute(i.title)}</item>"
        for i in items[:MAX_LISTED_ITEMS]
    ]
    if len(items) > MAX_LISTED_ITEMS:
        lines.append(f"... and {len(items) - MAX_LISTED_ITEMS} more")
    return "<items>\n" + "\n".join(lines) + "\n</items>"


def grant_kinds(grants: Grants) -> set[str]:
    """The kinds of grant held for Notion, in the words of a manifest's ``needs``."""
    return {"notion_database"} if grants.notion_databases else set()


# One Notion request may take this long. It stays under the activity timeouts, so a
# slow Notion fails the attempt, and Temporal's retry policy decides what happens next.
REQUEST_TIMEOUT_MS = 10_000

# The Notion API version of the calls that change a list's columns: the first that takes a
# status column with its options and their groups. Every other call keeps the SDK's version.
SCHEMA_WRITE_VERSION = "2026-03-11"
_schema_write: ContextVar[bool] = ContextVar("notion_schema_write", default=False)

# Notion's own name for the group of status options that mean the work is finished.
COMPLETE_GROUP = "Complete"


_DASHED_ID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_PLAIN_ID = re.compile(
    r"(?<![0-9a-zA-Z])[0-9a-fA-F]{32}(?![0-9a-zA-Z])|(?<=-)[0-9a-fA-F]{32}(?![0-9a-zA-Z])"
)


def _page_id_from_ref(ref: str) -> str | None:
    """A page ID from a Notion page URL or a bare ID (dashed or not)."""
    path = (ref or "").strip().split("?")[0].split("#")[0]
    found = _DASHED_ID.findall(path) or _PLAIN_ID.findall(path)
    return normalize_id(found[-1]) if found else None


COMMENT_REF_HEX = 12


def comment_ref(idem_key: str) -> str:
    """The reference a comment ends with: the start of its key's digest, short enough to read.
    It is only ever looked for among one item's comments by the agent's own account."""
    return "ref " + hashlib.sha256(idem_key.encode()).hexdigest()[:COMMENT_REF_HEX]


def carries_comment_ref(text: str, idem_key: str) -> bool:
    """Whether ``text`` carries the key's reference: the short form, or the whole hash
    that older comments end with. Only ask of the agent account's own comments."""
    digest = hashlib.sha256(idem_key.encode()).hexdigest()
    short, rest = digest[:COMMENT_REF_HEX], digest[COMMENT_REF_HEX:]
    return re.search(rf"ref {short}(?:{rest})?(?![0-9a-f])", text) is not None


def nudge_comment_text(payload: dict) -> tuple[str, str | None]:
    """The comment a nudge posts: its text and the Notion user to mention, if any.

    A Slack-matched assignee is a real Notion mention (the user object, rendered as
    their name); an assignee with no Slack match is a plain-name mention in the text;
    no assignee means the text alone. The card previews exactly this. A payload
    without assignee fields (a plain comment) comes back unchanged.
    """
    text = payload["comment"]
    if payload.get("assignee_slack_id") and payload.get("assignee_notion_id"):
        return text, payload["assignee_notion_id"]
    if payload.get("assignee_notion_id") and payload.get("assignee_name"):
        return f"@{payload['assignee_name']} {text}", None
    return text, None


def normalize_id(notion_id: str) -> str:
    """Notion IDs appear with and without hyphens; compare them without."""
    return notion_id.replace("-", "").lower()


def is_unreachable(err: Exception) -> bool:
    """True when Notion says the page or block is gone or not shared (404 or 403).

    Such a page is left out rather than failing the whole call; any other error
    (a rate limit, a server error) is not this and is retried.
    """
    return getattr(err, "status", None) in (403, 404)


# --- Notion API surface -------------------------------------------------------


class NotionAPI(Protocol):
    """The only Notion calls the connector is allowed to make."""

    async def query_database(
        self, database_id: str, filter: dict | None, limit: int | None = None
    ) -> list[dict]:
        """The list's rows, all of them or the first ``limit``: no more is asked for then."""
        ...

    async def create_page(
        self, database_id: str, properties: dict, children: list[dict]
    ) -> dict: ...

    async def retrieve_page(self, page_id: str) -> dict: ...

    async def retrieve_block(self, block_id: str) -> dict:
        """One block, for its ``parent`` (a page can sit under a block)."""
        ...

    async def retrieve_database(self, database_id: str) -> dict:
        """The database object: its ``title``, ``parent`` and ``data_sources`` (read only)."""
        ...

    async def retrieve_data_source(self, data_source_id: str) -> dict:
        """The data source object: its ``title`` is the name people see in Notion."""
        ...

    async def list_child_blocks(self, block_id: str) -> list[dict]:
        """Every child block of a page or block, following all pages of results."""
        ...

    async def list_users(self) -> list[dict]: ...

    async def bot_user_id(self) -> str:
        """The ID of the integration's own bot user (the author of its comments)."""
        ...

    async def create_comment(
        self, page_id: str, text: str, mention_user_id: str | None = None
    ) -> dict:
        """Add a comment to a page (needs the "Insert comments" capability).

        With ``mention_user_id`` the comment opens with a mention of that user,
        which Notion renders as their name and notifies them about.
        """
        ...

    async def list_comments(self, page_id: str) -> list[dict]:
        """Every unresolved comment on a page, following all pages of results
        (needs the "Read comments" capability)."""
        ...

    async def retrieve_schema(self, database_id: str) -> dict[str, dict]:
        """Return ``{property name: {"id", "type", "options", "complete"}}`` for a database.

        ``options`` lists option names for ``status`` and ``select`` properties
        and is empty otherwise; ``complete`` lists the options of a ``status`` property
        that sit in its Complete group. This only reads the schema.
        """
        ...

    # The two calls that write a schema. Only a person's click in setup reaches them
    # (``agentos.request_lists``); no agent tool does.

    async def create_database(
        self, parent_page_id: str, title: str, description: str, properties: dict
    ) -> str:
        """Create a database under a page and return its ID (needs "Insert content")."""
        ...

    async def add_properties(self, database_id: str, properties: dict) -> None:
        """Add columns, by name, to a database's first data source. A name the database
        already has would be changed, so the caller sends only names it does not have."""
        ...


class RealNotionAPI:
    """Wraps ``notion_client.AsyncClient``.

    The client speaks the Notion API version in which a database holds one or
    more data sources: queries and page creation go through the database's data
    sources, which are looked up once per database.

    One layer owns retries, and it is Temporal's. The SDK's own retries on 429
    and 5xx are off, and each request has a timeout well under the activity
    timeout, so a slow Notion fails the attempt instead of keeping it running.
    Every request first takes a token from the integration's ``NotionLimiter`` (see there
    for the rate and the two priorities); one tenant has one integration, so one limiter.
    ``http_client`` lets a test supply a client with a mocked transport.
    """

    def __init__(
        self,
        token: str,
        timeout_ms: int = REQUEST_TIMEOUT_MS,
        http_client: httpx.AsyncClient | None = None,
        limiter: NotionLimiter | None = None,
    ):
        import httpx
        from notion_client import AsyncClient

        # Every request this integration sends waits here first, whichever method sent it.
        self.limiter = limiter or NotionLimiter()
        http_client = http_client or httpx.AsyncClient()
        http_client.event_hooks["request"].append(self._wait_for_allowance)
        self._client = AsyncClient(
            auth=token, timeout_ms=timeout_ms, retry=False, client=http_client
        )
        self._data_sources: dict[str, list[str]] = {}

    async def _wait_for_allowance(self, request: httpx.Request) -> None:
        # The SDK fixes the version per client; its calls take no header of their own.
        if _schema_write.get():
            request.headers["Notion-Version"] = SCHEMA_WRITE_VERSION
        await self.limiter.acquire()

    async def aclose(self) -> None:
        """Close the connection pool this client owns. The nightly creator-access pass
        builds one client per creator and closes each after the pass."""
        await self._client.aclose()

    async def _data_source_ids(self, database_id: str) -> list[str]:
        key = normalize_id(database_id)
        if key not in self._data_sources:
            db = await self._client.databases.retrieve(database_id=database_id)
            self._data_sources[key] = [ds["id"] for ds in db.get("data_sources", [])]
        return self._data_sources[key]

    async def query_database(
        self, database_id: str, filter: dict | None, limit: int | None = None
    ) -> list[dict]:
        results: list[dict] = []
        for ds_id in await self._data_source_ids(database_id):
            cursor = None
            while True:
                kwargs: dict = {"data_source_id": ds_id}
                if filter:
                    kwargs["filter"] = filter
                if cursor:
                    kwargs["start_cursor"] = cursor
                resp = await self._client.data_sources.query(**kwargs)
                results.extend(r for r in resp.get("results", []) if r.get("object") == "page")
                if limit is not None and len(results) >= limit:
                    return results[:limit]
                if not resp.get("has_more"):
                    break
                cursor = resp.get("next_cursor")
        return results

    async def create_page(self, database_id: str, properties: dict, children: list[dict]) -> dict:
        ds_ids = await self._data_source_ids(database_id)
        if not ds_ids:
            raise ConnectorError("The granted database has no data source to create items in.")
        return await self._client.pages.create(
            parent={"type": "data_source_id", "data_source_id": ds_ids[0]},
            properties=properties,
            children=children,
        )

    async def retrieve_page(self, page_id: str) -> dict:
        return await self._client.pages.retrieve(page_id=page_id)

    async def retrieve_block(self, block_id: str) -> dict:
        return await self._client.blocks.retrieve(block_id=block_id)

    async def retrieve_database(self, database_id: str) -> dict:
        return await self._client.databases.retrieve(database_id=database_id)

    async def retrieve_data_source(self, data_source_id: str) -> dict:
        return await self._client.data_sources.retrieve(data_source_id=data_source_id)

    async def list_child_blocks(self, block_id: str) -> list[dict]:
        blocks: list[dict] = []
        cursor = None
        while True:
            kwargs: dict = {"block_id": block_id}
            if cursor:
                kwargs["start_cursor"] = cursor
            resp = await self._client.blocks.children.list(**kwargs)
            blocks.extend(resp.get("results", []))
            if not resp.get("has_more"):
                break
            cursor = resp.get("next_cursor")
        return blocks

    async def retrieve_schema(self, database_id: str) -> dict[str, dict]:
        """Read the property schema from the database's first data source.

        A read with the same token the agent already uses, on a granted
        database only. Nothing here edits the schema.
        """
        ds_ids = await self._data_source_ids(database_id)
        if not ds_ids:
            raise ConnectorError("The granted database has no data source.")
        ds = await self._client.data_sources.retrieve(data_source_id=ds_ids[0])
        schema: dict[str, dict] = {}
        for name, prop in (ds.get("properties") or {}).items():
            ptype = prop.get("type", "")
            options: list[dict] = []
            finished: set[str] = set()
            if ptype in ("status", "select"):
                body = prop.get(ptype) or {}
                options = body.get("options", [])
                finished = {
                    option_id
                    for group in body.get("groups", [])
                    if group.get("name") == COMPLETE_GROUP
                    for option_id in group.get("option_ids", [])
                }
            schema[name] = {
                "id": prop.get("id", ""),
                "type": ptype,
                "options": [o.get("name", "") for o in options],
                "complete": [o.get("name", "") for o in options if o.get("id") in finished],
            }
        return schema

    async def create_database(
        self, parent_page_id: str, title: str, description: str, properties: dict
    ) -> str:
        token = _schema_write.set(True)
        try:
            made = await self._client.databases.create(
                parent={"type": "page_id", "page_id": parent_page_id},
                title=[{"type": "text", "text": {"content": title}}],
                description=[{"type": "text", "text": {"content": description}}],
                initial_data_source={"properties": properties},
            )
        finally:
            _schema_write.reset(token)
        return made["id"]

    async def add_properties(self, database_id: str, properties: dict) -> None:
        ds_ids = await self._data_source_ids(database_id)
        if not ds_ids:
            raise ConnectorError("The database has no data source to add columns to.")
        token = _schema_write.set(True)
        try:
            await self._client.data_sources.update(data_source_id=ds_ids[0], properties=properties)
        finally:
            _schema_write.reset(token)

    async def create_comment(
        self, page_id: str, text: str, mention_user_id: str | None = None
    ) -> dict:
        rich_text: list[dict] = []
        if mention_user_id:
            rich_text.append(
                {"type": "mention", "mention": {"type": "user", "user": {"id": mention_user_id}}}
            )
            text = f" {text}"
        rich_text.append({"type": "text", "text": {"content": text}})
        return await self._client.comments.create(parent={"page_id": page_id}, rich_text=rich_text)

    async def list_comments(self, page_id: str) -> list[dict]:
        comments: list[dict] = []
        cursor = None
        while True:
            kwargs: dict = {"block_id": page_id}
            if cursor:
                kwargs["start_cursor"] = cursor
            resp = await self._client.comments.list(**kwargs)
            comments.extend(resp.get("results", []))
            if not resp.get("has_more"):
                break
            cursor = resp.get("next_cursor")
        return comments

    async def bot_user_id(self) -> str:
        return (await self._client.users.me())["id"]

    async def list_users(self) -> list[dict]:
        users: list[dict] = []
        cursor = None
        while True:
            kwargs: dict = {}
            if cursor:
                kwargs["start_cursor"] = cursor
            resp = await self._client.users.list(**kwargs)
            users.extend(resp.get("results", []))
            if not resp.get("has_more"):
                break
            cursor = resp.get("next_cursor")
        return users


class FakeNotionAPI:
    """In-memory Notion for tests, with call counters.

    Pages are stored per database in Notion's response shape: keyed by the
    schema's current property name, each value carrying its property ``id``.
    Filters and page creation take property IDs and resolve them through the
    schema set with ``set_schema``; an ID the schema does not know is an error,
    as it is in Notion. Only the filter forms the connector uses are understood.
    ``clock`` says when a page is made or changed; as in Notion, a page shows the whole minute.
    """

    def __init__(
        self, users: list[dict] | None = None, clock: Callable[[], datetime] | None = None
    ):
        self.clock = clock or (lambda: datetime.now(UTC))
        self.databases: dict[str, dict[str, dict]] = {}
        self.schemas: dict[str, dict[str, dict]] = {}
        self.users: list[dict] = list(users or [])
        self.calls: list[tuple[str, dict]] = []
        # Pages outside any database, by normalized ID (page grants and trees).
        self.free_pages: dict[str, dict] = {}
        # Child blocks by normalized parent ID (a page or a block), and every
        # block by normalized ID, for parent walks.
        self.children: dict[str, list[dict]] = {}
        self.blocks: dict[str, dict] = {}
        # Title and parent of a database, by normalized ID (see ``set_database_info``).
        self.database_info: dict[str, dict] = {}
        self.comments: dict[str, list[dict]] = {}
        self._fail_next_query: Exception | None = None
        self._fail_retrieves: Exception | None = None
        # The body blocks of pages created through ``create_page``, by page ID.
        self.bodies: dict[str, list[dict]] = {}
        self.bot_id = "notion-bot"
        # Injection points for the failures a write meets in production. See the methods.
        self._fail_after_write = dict.fromkeys(("create", "comment", "database", "columns"), 0)
        self._hang_after_write: dict[str, list[Hang]] = {k: [] for k in self._fail_after_write}
        self._hang_before_write: dict[str, list[Hang]] = {k: [] for k in self._fail_after_write}
        self._refuse_schema_writes: Exception | None = None
        self._hang_reads: list[tuple[str | None, Hang]] = []
        self._visibility_delay = 0
        self._revoke_after_write: Exception | None = None
        self._hidden: dict[str, int] = {}
        self._hidden_comments: dict[str, int] = {}

    # Test hooks.

    def fail_after_write(self, kind: str = "create", times: int = 1) -> None:
        """The next ``times`` writes of ``kind`` ("create", "comment", "database" or
        "columns") take effect and then raise a timeout, as when the response is lost."""
        self._fail_after_write[kind] = times

    def revoke_after_write(self, error: Exception) -> None:
        """Make the query that follows the next write that takes effect raise ``error``, as
        when the token is revoked right after it."""
        self._revoke_after_write = error

    def hang_after_write(self, kind: str = "create") -> Hang:
        """The next write of ``kind`` takes effect, then waits until the returned ``Hang``
        is released. Another write meanwhile runs normally: this is how two attempts
        overlap."""
        hang = Hang()
        self._hang_after_write[kind].append(hang)
        return hang

    def hang_before_write(self, kind: str) -> Hang:
        """The next write of ``kind`` ("columns") waits before it takes effect, as a request
        still on its way does."""
        hang = Hang()
        self._hang_before_write[kind].append(hang)
        return hang

    def hang_next_read(self, method: str | None = None) -> Hang:
        """The next read waits until the returned ``Hang`` is released, as a slow Notion
        read does. ``method`` names ``query_database``, ``retrieve_page`` or
        ``list_child_blocks``; None hangs the next read of any of them. Other reads run normally."""
        hang = Hang()
        self._hang_reads.append((method, hang))
        return hang

    def _take_read_hang(self, method: str) -> Hang | None:
        for i, (want, hang) in enumerate(self._hang_reads):
            if want is None or want == method:
                del self._hang_reads[i]
                return hang
        return None

    def delay_visibility(self, calls: int) -> None:
        """A page, comment or database created from now on is left out of the next ``calls``
        reads that would list it (``query_database``, ``list_comments``,
        ``list_child_blocks``), as when Notion's search lags a write."""
        self._visibility_delay = calls

    def read_body(self, page_id: str) -> list[str]:
        """The text of each body block of a page created through ``create_page``."""
        return [
            "".join(t["text"]["content"] for t in block[block["type"]]["rich_text"])
            for block in self.bodies.get(normalize_id(page_id), [])
        ]

    def add_comment_by(self, page_id: str, text: str, author_id: str) -> dict:
        """Store a comment written by someone other than the integration."""
        comment = self._store_comment(page_id, text, author_id)
        return copy.deepcopy(comment)

    def refuse_schema_writes(self, error: Exception | None) -> None:
        """Make every create_database and add_properties raise ``error`` and change nothing,
        as when the connection may not add content. None lets them through again."""
        self._refuse_schema_writes = error

    def fail_next_query(self, error: Exception) -> None:
        """Make the next query_database raise ``error``."""
        self._fail_next_query = error

    def fail_retrieves(self, error: Exception) -> None:
        """Make every retrieve_page raise ``error``, as when the token is no longer taken."""
        self._fail_retrieves = error

    def add_database(self, database_id: str) -> None:
        self.databases.setdefault(normalize_id(database_id), {})

    def set_database_info(
        self,
        database_id: str,
        title: str,
        parent: dict | None = None,
        data_source_title: str | None = None,
    ) -> None:
        """Set what ``retrieve_database`` returns for a database: its title and parent.

        With ``data_source_title`` the database has one data source of that title, as in
        Notion's 2025 model: the container and its single source can be named differently.
        """
        self.database_info[normalize_id(database_id)] = {
            "title": title,
            "parent": parent or {"type": "workspace", "workspace": True},
            "data_source_title": data_source_title,
        }

    def set_schema(self, database_id: str, schema: dict[str, dict]) -> None:
        """Set the property schema: ``{name: {"id", "type", "options"?}}``."""
        self.schemas[normalize_id(database_id)] = {
            name: {"options": [], "complete": [], **copy.deepcopy(prop)}
            for name, prop in schema.items()
        }

    def add_page(self, database_id: str, properties: dict, made_by: str = "a-person") -> dict:
        """Store a page. Property keys may be IDs or current names."""
        db_key = normalize_id(database_id)
        page_id = str(uuid.uuid4())
        page = {
            "object": "page",
            "id": page_id,
            "url": f"https://www.notion.so/{page_id.replace('-', '')}",
            "parent": {
                "type": "data_source_id",
                "data_source_id": f"ds-{db_key}",
                "database_id": database_id,
            },
            "created_time": self.clock().strftime("%Y-%m-%dT%H:%M:00.000Z"),
            "created_by": {"object": "user", "id": made_by},
            "properties": self._to_response_properties(db_key, properties),
        }
        page |= {
            "last_edited_time": page["created_time"],
            "last_edited_by": {"object": "user", "id": made_by},
        }
        self.databases.setdefault(db_key, {})[page_id] = page
        return copy.deepcopy(page)

    def edit_item(self, page_id: str, by: str = "a-person", title: str | None = None) -> None:
        """Somebody changes an item of a list."""
        for key, pages in self.databases.items():
            for page in pages.values():
                if normalize_id(page["id"]) != normalize_id(page_id):
                    continue
                page["last_edited_time"] = self.clock().strftime("%Y-%m-%dT%H:%M:00.000Z")
                page["last_edited_by"] = {"object": "user", "id": by}
                if title is not None:
                    name = {"title": [{"text": {"content": title}}]}
                    page["properties"] |= self._to_response_properties(key, {"Name": name})

    def add_free_page(
        self,
        page_id: str,
        title: str = "Page",
        parent: dict | None = None,
        in_trash: bool = False,
        made_by: str = "a-person",
    ) -> None:
        """Store a page that is not in a database, such as a granted root page."""
        self.free_pages[normalize_id(page_id)] = {
            "object": "page",
            "id": page_id,
            "url": f"https://www.notion.so/{normalize_id(page_id)}",
            "in_trash": in_trash,
            "last_edited_time": "2026-01-01T00:00:00.000Z",
            "created_by": {"object": "user", "id": made_by},
            "last_edited_by": {"object": "user", "id": made_by},
            "parent": parent or {"type": "workspace", "workspace": True},
            "properties": {
                "title": {
                    "id": "title",
                    "type": "title",
                    "title": [_rich({"text": {"content": title}})],
                }
            },
        }

    def set_blocks(self, parent_id: str, blocks: list[dict]) -> None:
        """Replace a page's or block's child blocks (see ``text_block``)."""
        key = normalize_id(parent_id)
        if key in self.children and key in self.free_pages:
            # Replacing a page's blocks is an edit: Notion moves the page's edit time.
            self.free_pages[key]["last_edited_time"] = datetime.now(UTC).strftime(
                "%Y-%m-%dT%H:%M:%S.000Z"
            )
        self.children[key] = []
        for block in blocks:
            self._attach_block(key, copy.deepcopy(block))

    def _attach_block(self, parent_key: str, block: dict) -> None:
        parent_type = "page_id" if parent_key in self.free_pages else "block_id"
        block["parent"] = {"type": parent_type, parent_type: parent_key}
        block.setdefault("in_trash", False)
        nested = block.pop("_children", [])
        self.blocks[normalize_id(block["id"])] = block
        self.children.setdefault(parent_key, []).append(block)
        for child in nested:
            self._attach_block(normalize_id(block["id"]), copy.deepcopy(child))

    def add_page_tree(self, page_id: str, tree: dict, parent: dict | None = None) -> None:
        """Add a page and everything under it.

        ``tree`` is ``{"title": str, "blocks": [text_block(...)], "children":
        [{"id": str, ...tree of the child page}]}``. Each child page is added
        with a ``child_page`` block in its parent, after the parent's text.
        """
        self.add_free_page(page_id, tree.get("title", "Page"), parent=parent)
        self.set_blocks(page_id, tree.get("blocks", []))
        for child in tree.get("children", []):
            self.add_page_tree(
                child["id"], child, parent={"type": "page_id", "page_id": normalize_id(page_id)}
            )
            self._attach_block(
                normalize_id(page_id),
                {
                    "id": child["id"],
                    "type": "child_page",
                    "has_children": False,
                    "child_page": {"title": child.get("title", "Page")},
                },
            )

    def move_page(self, page_id: str, parent: dict) -> None:
        """Re-parent a page, as a person moving it in Notion would."""
        self.free_pages[normalize_id(page_id)]["parent"] = parent

    def trash_page(self, page_id: str) -> None:
        key = normalize_id(page_id)
        if key in self.free_pages:
            self.free_pages[key]["in_trash"] = True
            return
        for pages in self.databases.values():
            for stored_id, page in pages.items():
                if normalize_id(stored_id) == key:
                    page["in_trash"] = True
                    return
        raise KeyError(page_id)

    def remove_child_page(self, parent_id: str, page_id: str) -> None:
        """Drop a page's ``child_page`` block from its parent and delete the page."""
        key = normalize_id(parent_id)
        self.children[key] = [
            b
            for b in self.children.get(key, [])
            if not (b["type"] == "child_page" and normalize_id(b["id"]) == normalize_id(page_id))
        ]
        self.free_pages.pop(normalize_id(page_id), None)

    def set_status(self, page_id: str, prop: str, status: str) -> None:
        for db_key, pages in self.databases.items():
            if page_id in pages:
                name, prop_id = self._lookup(db_key, prop)
                pages[page_id]["properties"][name] = {
                    "id": prop_id,
                    "type": "status",
                    "status": {"name": status},
                }
                return
        raise KeyError(page_id)

    def set_people(self, page_id: str, prop: str, user_ids: list[str]) -> None:
        for db_key, pages in self.databases.items():
            if page_id in pages:
                name, prop_id = self._lookup(db_key, prop)
                pages[page_id]["properties"][name] = {
                    "id": prop_id,
                    "type": "people",
                    "people": [{"id": u} for u in user_ids],
                }
                return
        raise KeyError(page_id)

    def all_pages(self, database_id: str) -> list[dict]:
        return list(self.databases.get(normalize_id(database_id), {}).values())

    def count(self, method: str) -> int:
        return sum(1 for name, _ in self.calls if name == method)

    # NotionAPI.

    async def query_database(
        self, database_id: str, filter: dict | None, limit: int | None = None
    ) -> list[dict]:
        self.calls.append(("query_database", {"database_id": database_id, "filter": filter}))
        hang = self._take_read_hang("query_database")
        if hang is not None:
            await hang.wait()
        if self._fail_next_query is not None:
            error, self._fail_next_query = self._fail_next_query, None
            raise error
        db_key = normalize_id(database_id)
        by_property = bool(filter) and "timestamp" not in filter
        name = self._name_for_id(db_key, filter["property"]) if by_property else None
        pages = self.databases.get(db_key, {}).values()
        found = [
            copy.deepcopy(p)
            for p in pages
            if p["id"] not in self._hidden and _matches(p, name, filter)
        ]
        self._tick(self._hidden)
        return found if limit is None else found[:limit]

    async def create_page(self, database_id: str, properties: dict, children: list[dict]) -> dict:
        self.calls.append(("create_page", {"database_id": database_id, "properties": properties}))
        db_key = normalize_id(database_id)
        for key in properties:
            self._name_for_id(db_key, key)
        for value in properties.values():
            for item in value.get("title", []) + value.get("rich_text", []):
                _check_text_length(item["text"]["content"])
        for child in children:
            for item in child[child["type"]]["rich_text"]:
                _check_text_length(item["text"]["content"])
        page = self.add_page(database_id, properties, made_by=self.bot_id)
        self.bodies[normalize_id(page["id"])] = copy.deepcopy(children)
        if self._visibility_delay:
            self._hidden[page["id"]] = self._visibility_delay
        await self._after_write("create")
        return page

    async def retrieve_page(self, page_id: str) -> dict:
        self.calls.append(("retrieve_page", {"page_id": page_id}))
        if self._fail_retrieves is not None:
            raise self._fail_retrieves
        hang = self._take_read_hang("retrieve_page")
        if hang is not None:
            await hang.wait()
        for pages in self.databases.values():
            for stored_id, page in pages.items():
                if normalize_id(stored_id) == normalize_id(page_id):
                    return copy.deepcopy(page)
        if normalize_id(page_id) in self.free_pages:
            return copy.deepcopy(self.free_pages[normalize_id(page_id)])
        raise FakeNotFound(page_id)

    async def retrieve_block(self, block_id: str) -> dict:
        self.calls.append(("retrieve_block", {"block_id": block_id}))
        block = self.blocks.get(normalize_id(block_id))
        if block is None:
            raise FakeNotFound(block_id)
        return copy.deepcopy(block)

    async def retrieve_database(self, database_id: str) -> dict:
        self.calls.append(("retrieve_database", {"database_id": database_id}))
        key = normalize_id(database_id)
        if key not in self.databases and key not in self.database_info:
            raise FakeNotFound(database_id)
        info = self.database_info.get(key, {"title": "", "parent": {"type": "workspace"}})
        obj = {
            "object": "database",
            "id": database_id,
            "title": [_rich({"text": {"content": info["title"]}})],
            "parent": copy.deepcopy(info["parent"]),
            "description": [_rich({"text": {"content": info.get("description", "")}})],
            "in_trash": info.get("in_trash", False),
        }
        if info.get("data_source_title") is not None:
            obj["data_sources"] = [{"id": f"ds-{key}", "name": info["data_source_title"]}]
        return obj

    async def retrieve_data_source(self, data_source_id: str) -> dict:
        self.calls.append(("retrieve_data_source", {"data_source_id": data_source_id}))
        info = self.database_info.get(data_source_id.removeprefix("ds-"))
        if info is None or info.get("data_source_title") is None:
            raise FakeNotFound(data_source_id)
        return {
            "object": "data_source",
            "id": data_source_id,
            "title": [_rich({"text": {"content": info["data_source_title"]}})],
        }

    async def list_child_blocks(self, block_id: str) -> list[dict]:
        self.calls.append(("list_child_blocks", {"block_id": block_id}))
        if hang := self._take_read_hang("list_child_blocks"):
            await hang.wait()
        key = normalize_id(block_id)
        in_database = any(
            normalize_id(page_id) == key for pages in self.databases.values() for page_id in pages
        )
        if key not in self.free_pages and key not in self.blocks and not in_database:
            raise FakeNotFound(block_id)
        found = [
            copy.deepcopy(b) for b in self.children.get(key, []) if b["id"] not in self._hidden
        ]
        self._tick(self._hidden)
        return found

    async def create_database(
        self, parent_page_id: str, title: str, description: str, properties: dict
    ) -> str:
        self.calls.append(
            (
                "create_database",
                {
                    "parent_page_id": parent_page_id,
                    "title": title,
                    "description": description,
                    "properties": copy.deepcopy(properties),
                },
            )
        )
        if self._refuse_schema_writes is not None:
            raise self._refuse_schema_writes
        parent_key = normalize_id(parent_page_id)
        if parent_key not in self.free_pages:
            raise FakeNotFound(parent_page_id)
        database_id = str(uuid.uuid4())
        self.add_database(database_id)
        self.set_database_info(
            database_id, title, {"type": "page_id", "page_id": parent_page_id}, title
        )
        self.database_info[normalize_id(database_id)]["description"] = description
        self.set_schema(database_id, {n: _fake_column(p) for n, p in properties.items()})
        self._attach_block(
            parent_key,
            {
                "id": database_id,
                "type": "child_database",
                "has_children": False,
                "child_database": {"title": title},
            },
        )
        if self._visibility_delay:
            self._hidden[database_id] = self._visibility_delay
        await self._after_write("database")
        return database_id

    async def add_properties(self, database_id: str, properties: dict) -> None:
        self.calls.append(
            (
                "add_properties",
                {"database_id": database_id, "properties": copy.deepcopy(properties)},
            )
        )
        if self._refuse_schema_writes is not None:
            raise self._refuse_schema_writes
        if self._hang_before_write["columns"]:
            await self._hang_before_write["columns"].pop(0).wait()
        schema = self.schemas[normalize_id(database_id)]
        for name, prop in properties.items():
            # As in Notion, a name that is there is changed, keeping its ID.
            kept = schema.get(name, {}).get("id")
            schema[name] = _fake_column(prop) | ({"id": kept} if kept else {})
        await self._after_write("columns")

    async def create_comment(
        self, page_id: str, text: str, mention_user_id: str | None = None
    ) -> dict:
        self.calls.append(
            ("create_comment", {"page_id": page_id, "mention_user_id": mention_user_id})
        )
        comment = self._store_comment(page_id, text, self.bot_id, mention_user_id)
        if self._visibility_delay:
            self._hidden_comments[comment["id"]] = self._visibility_delay
        await self._after_write("comment")
        return copy.deepcopy(comment)

    async def list_comments(self, page_id: str) -> list[dict]:
        self.calls.append(("list_comments", {"page_id": page_id}))
        found = [
            copy.deepcopy(c)
            for c in self.comments.get(normalize_id(page_id), [])
            if c["id"] not in self._hidden_comments
        ]
        self._tick(self._hidden_comments)
        return found

    async def bot_user_id(self) -> str:
        self.calls.append(("bot_user_id", {}))
        return self.bot_id

    def _store_comment(
        self, page_id: str, text: str, author_id: str, mention_user_id: str | None = None
    ) -> dict:
        rich_text: list[dict] = []
        if mention_user_id:
            rich_text.append(
                {"type": "mention", "mention": {"type": "user", "user": {"id": mention_user_id}}}
            )
            text = f" {text}"
        _check_text_length(text)
        rich_text.append(_rich({"text": {"content": text}}))
        comment = {
            "object": "comment",
            "id": str(uuid.uuid4()),
            "created_by": {"object": "user", "id": author_id},
            "rich_text": rich_text,
        }
        self.comments.setdefault(normalize_id(page_id), []).append(comment)
        return comment

    async def _after_write(self, kind: str) -> None:
        """Run the injected failure of a write that has already taken effect."""
        if self._revoke_after_write is not None:
            self._fail_next_query, self._revoke_after_write = self._revoke_after_write, None
        if self._hang_after_write[kind]:
            await self._hang_after_write[kind].pop(0).wait()
        if self._fail_after_write[kind]:
            self._fail_after_write[kind] -= 1
            raise TimeoutError(f"simulated lost response after the {kind} took effect")

    @staticmethod
    def _tick(hidden: dict[str, int]) -> None:
        for key in list(hidden):
            hidden[key] -= 1
            if hidden[key] <= 0:
                del hidden[key]

    async def list_users(self) -> list[dict]:
        self.calls.append(("list_users", {}))
        return copy.deepcopy(self.users)

    async def retrieve_schema(self, database_id: str) -> dict[str, dict]:
        self.calls.append(("retrieve_schema", {"database_id": database_id}))
        return copy.deepcopy(self.schemas.get(normalize_id(database_id), {}))

    # Schema resolution.

    def _name_for_id(self, db_key: str, prop_id: str) -> str:
        """Resolve a property ID to its current name, as Notion would."""
        schema = self.schemas.get(db_key)
        if schema is None:
            return prop_id
        for name, prop in schema.items():
            if prop["id"] == prop_id:
                return name
        raise ValueError(f"Could not find property with id {prop_id!r}")

    def _lookup(self, db_key: str, key: str) -> tuple[str, str | None]:
        """Resolve an ID or a current name to ``(name, id)``."""
        schema = self.schemas.get(db_key) or {}
        for name, prop in schema.items():
            if prop["id"] == key:
                return name, prop["id"]
        if key in schema:
            return key, schema[key]["id"]
        return key, None

    def _to_response_properties(self, db_key: str, properties: dict) -> dict:
        """Turn request-shaped property values into the shape Notion returns."""
        out: dict = {}
        for key, value in properties.items():
            name, prop_id = self._lookup(db_key, key)
            if "title" in value:
                shaped = {"type": "title", "title": [_rich(t) for t in value["title"]]}
            elif "rich_text" in value:
                shaped = {"type": "rich_text", "rich_text": [_rich(t) for t in value["rich_text"]]}
            elif "people" in value:
                shaped = {"type": "people", "people": [{"id": p["id"]} for p in value["people"]]}
            elif "status" in value:
                shaped = {"type": "status", "status": value["status"]}
            else:
                shaped = copy.deepcopy(value)
            out[name] = {"id": prop_id, **shaped}
        return out


class Hang:
    """A call held open until a test lets it go — a Notion write or read, or a Slack edit.
    ``reached`` is set once it is waiting."""

    def __init__(self) -> None:
        self.reached = asyncio.Event()
        self._gate = asyncio.Event()

    def release(self) -> None:
        self._gate.set()

    async def wait(self) -> None:
        self.reached.set()
        await self._gate.wait()


class FakeNotFound(KeyError):
    """A missing page or block, carrying the HTTP status Notion would send."""

    status = 404


class FakeBadRequest(ValueError):
    """What Notion answers to a request it rejects, with its HTTP status."""

    status = 400


def _fake_column(prop: dict) -> dict:
    """A column as ``retrieve_schema`` returns it, from the property a request sends."""
    [(kind, body)] = prop.items()
    options = body.get("options", [])
    return {
        "id": "title" if kind == "title" else uuid.uuid4().hex[:4],
        "type": kind,
        "options": [o["name"] for o in options],
        "complete": [o["name"] for o in options if o.get("group") == COMPLETE_GROUP],
    }


def _check_text_length(text: str) -> None:
    if len(text) > NOTION_TEXT_MAX:
        raise FakeBadRequest(f"text is {len(text)} characters; Notion allows {NOTION_TEXT_MAX}")


def text_block(
    kind: str,
    text: str = "",
    block_id: str | None = None,
    children: list[dict] | None = None,
    cells: list[str] | None = None,
    has_header: bool = False,
) -> dict:
    """A Notion block in response shape, for the fake. ``kind`` is the block type.

    A ``table_row`` takes ``cells`` instead of ``text``, and a ``table`` its rows as children and
    ``has_header`` when the first of them names the columns. Nested ``children`` are
    attached by ``FakeNotionAPI.set_blocks`` when the block is a child of a page.
    """
    block_id = block_id or str(uuid.uuid4())
    if kind == "table_row":
        body: dict = {"cells": [[_rich({"text": {"content": c}})] for c in (cells or [])]}
    elif kind == "table":
        body = {"has_column_header": has_header}
    else:
        body = {"rich_text": [_rich({"text": {"content": text}})]}
    return {
        "object": "block",
        "id": block_id,
        "type": kind,
        kind: body,
        "has_children": bool(children),
        "_children": children or [],
    }


def _rich(t: dict) -> dict:
    content = t.get("plain_text") or t.get("text", {}).get("content", "")
    return {"type": "text", "text": {"content": content}, "plain_text": content}


def _plain(rich: list[dict]) -> str:
    return "".join(t.get("plain_text") or t.get("text", {}).get("content", "") for t in rich)


def _matches(page: dict, prop_name: str | None, filter: dict | None) -> bool:
    if not filter:
        return True
    if timestamp := filter.get("timestamp"):
        since = datetime.fromisoformat(filter[timestamp]["on_or_after"])
        return datetime.fromisoformat(page[timestamp]) >= since
    prop = page["properties"].get(prop_name, {})
    if "title" in filter:
        return filter["title"]["contains"].lower() in _plain(prop.get("title", [])).lower()
    if "rich_text" in filter:
        return _plain(prop.get("rich_text", [])) == filter["rich_text"]["equals"]
    if "people" in filter:
        return any(p["id"] == filter["people"]["contains"] for p in prop.get("people", []))
    raise ValueError(f"FakeNotionAPI does not understand filter {filter}")


# --- Grant check --------------------------------------------------------------

# Notion property types each role may have.
EXPECTED_TYPES = {
    "title": ("title",),
    "status": ("status", "select"),
    "requested_by": ("people",),
    "request_id": ("rich_text",),
    "assignee": ("people",),
}


@dataclass
class GrantCheck:
    """Result of checking one grant's property mapping against the live schema.

    ``resolved`` maps each role to the Notion property ID found for it.
    ``problems`` make the agent unavailable (at publish, or at the worker's
    health check); ``notes`` are worth knowing but do not (a property renamed
    in Notion is still found by its ID). A broken assignee mapping is a note,
    not a problem: it disables only the nudge, which then comments without a
    mention, never the agent.
    """

    resolved: dict[str, str] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def _grant_role_config(grant: NotionDatabaseGrant) -> dict[str, tuple[str, str | None]]:
    roles = {
        "title": (grant.title_prop, grant.title_prop_id),
        "status": (grant.status_prop, grant.status_prop_id),
        "requested_by": (grant.requested_by_prop, grant.requested_by_prop_id),
        "request_id": (grant.request_id_prop, grant.request_id_prop_id),
    }
    # The assignee is optional: unconfigured, it is not checked at all; configured, it
    # is held to the same rules as the other roles, but a failure is reported as a
    # nudge-only note (see check_grant), never as a problem that disables the agent.
    if grant.assignee_prop or grant.assignee_prop_id:
        roles["assignee"] = (grant.assignee_prop, grant.assignee_prop_id)
    return roles


def _find_by_name_loosely(schema: dict[str, dict], name: str) -> tuple[str, str] | None:
    """Find a near-match: same name ignoring case and surrounding whitespace."""
    wanted = name.strip().casefold()
    for actual in schema:
        if actual.strip().casefold() == wanted:
            return actual, _describe_difference(name, actual)
    return None


def _describe_difference(configured: str, actual: str) -> str:
    if actual.rstrip() != actual and actual.rstrip() == configured:
        return "trailing space"
    if actual.lstrip() != actual and actual.lstrip() == configured:
        return "leading space"
    if actual.strip() == configured.strip():
        return "surrounding whitespace differs"
    return "different letter case"


async def check_grant(api: NotionAPI, grant: NotionDatabaseGrant, require_ids: bool) -> GrantCheck:
    """Check a grant's property mapping against the database's live schema.

    This only reads the schema of the granted database with the agent's own
    token. It never creates, renames or edits a property: a missing property is
    reported as a problem for a person to fix in Notion.

    With ``require_ids`` true (the worker), a role without a configured property
    ID is a problem. With it false (the check command), a role without an ID is
    looked up by exact name so its ID can be printed; a near-match by name is
    still a problem, because the agent must not guess which property was meant.

    The assignee is the exception: its failures are reported as notes, for the
    console's grant check and the health log, because a broken assignee mapping
    disables only the nudge (a comment without a mention), never the agent.
    """
    schema = await api.retrieve_schema(grant.id)
    by_id = {prop["id"]: (name, prop) for name, prop in schema.items()}
    result = GrantCheck()

    for role, (configured_name, configured_id) in _grant_role_config(grant).items():
        sink = result.notes if role == "assignee" else result.problems
        found: tuple[str, dict] | None = None
        if configured_id:
            found = by_id.get(configured_id)
            if found is None:
                sink.append(f"{role}: no property with ID '{configured_id}' in the database")
                continue
            if found[0] != configured_name:
                result.notes.append(
                    f"{role}: configured name '{configured_name}' is now '{found[0]}' in Notion"
                )
        else:
            if require_ids:
                sink.append(f"{role}: no property ID configured; run agentos.check_grants")
            if configured_name in schema:
                found = (configured_name, schema[configured_name])
            else:
                near = _find_by_name_loosely(schema, configured_name)
                if near is None:
                    sink.append(f"{role}: no property named '{configured_name}' in the database")
                else:
                    sink.append(
                        f"{role}: no property named '{configured_name}'; "
                        f"found '{near[0]}' ({near[1]})"
                    )
                continue

        name, prop = found
        result.resolved[role] = prop["id"]
        if prop["type"] not in EXPECTED_TYPES[role]:
            expected = " or ".join(EXPECTED_TYPES[role])
            sink.append(f"{role}: property '{name}' has type '{prop['type']}', expected {expected}")
        if role == "status" and prop["type"] in ("status", "select"):
            for done in grant.done_values:
                if done not in prop.get("options", []):
                    result.problems.append(
                        f"status: done value '{done}' is not an option of property '{name}'"
                    )
    return result


@dataclass
class LiveObject:
    """What Notion says a granted database or page is called and where it sits.

    ``title`` is the object's own live title; ``parent`` reads like ``page 'Handbook'``,
    ``database 'Tasks'`` or ``workspace``. Either is None when Notion would not show it
    to the integration. Titles only, never page text.
    """

    title: str | None = None
    parent: str | None = None


_MAX_PARENT_HOPS = 6


def _page_title(page: dict) -> str:
    for prop in (page.get("properties") or {}).values():
        if prop.get("type") == "title":
            return _plain(prop.get("title", []))
    return ""


async def _parent_label(api: NotionAPI, parent: dict) -> str:
    """The first ancestor's kind and title; a block parent is followed up to a page."""
    for _ in range(_MAX_PARENT_HOPS):
        kind = parent.get("type")
        if kind == "workspace":
            return "workspace"
        try:
            if parent.get("database_id"):
                db = await api.retrieve_database(parent["database_id"])
                return f"database '{_plain(db.get('title', []))}'"
            if kind == "page_id":
                page = await api.retrieve_page(parent["page_id"])
                return f"page '{_page_title(page)}'"
            if kind == "block_id":
                parent = (await api.retrieve_block(parent["block_id"])).get("parent") or {}
                continue
        except Exception as err:
            if is_unreachable(err):
                return "not shared with the integration"
            raise
        break
    return "unknown"


async def describe_object(api: NotionAPI, kind: str, object_id: str) -> LiveObject:
    """Fetch the live title and first parent of a granted database (``kind`` ``database``)
    or page. An object or parent Notion refuses to show (403, 404) leaves that field None
    or says so; any other failure propagates for the caller to judge.

    A database's live title is its single data source's title when it has one: in Notion's
    2025 model the container and its data sources are named separately, and the data
    source's title is the name people see as the database name. One extra read, only for
    a single-source database; a source Notion refuses to show leaves the container's title.
    """
    try:
        if kind == "database":
            obj = await api.retrieve_database(object_id)
            title = _plain(obj.get("title", []))
            sources = obj.get("data_sources") or []
            if len(sources) == 1:
                try:
                    source = await api.retrieve_data_source(sources[0]["id"])
                    title = _plain(source.get("title", [])) or title
                except Exception as err:
                    if not is_unreachable(err):
                        raise
        else:
            obj = await api.retrieve_page(object_id)
            title = _page_title(obj)
    except Exception as err:
        if is_unreachable(err):
            return LiveObject()
        raise
    return LiveObject(title, await _parent_label(api, obj.get("parent") or {}))


async def check_page_grant(api: NotionAPI, grant: NotionPageGrant) -> list[str]:
    """Problems with a page grant: the page must be readable and not trashed.

    A read only, with the agent's own token. Returns an empty list when the
    page is fine. A problem names the grant only: no error details, never page text.
    """
    try:
        page = await api.retrieve_page(grant.id)
    except Exception:  # noqa: BLE001 - any failure to read means the grant is unusable
        problem = (
            f"page '{grant.name}' cannot be read: open the page in Notion and check that this "
            "app is under ••• > Connections"
        )
        return [problem]
    if page.get("in_trash") or page.get("archived"):
        return [f"page '{grant.name}' is in the trash or archived"]
    return []


# --- Per-tenant directory cache ------------------------------------------------

USER_CACHE_TTL_SECONDS = 600.0


class NotionUserCache:
    """What one tenant's Notion workspace says about people, kept for a while.

    One instance lives in the tenant's runtime, so every connector built for a call
    shares it. A lookup of a person reads the whole user list once and keeps it
    as an email-to-ID map and an ID-to-person map until they expire. An email
    missing from the map is a cached "no match" for the same time, so a requester
    with no Notion account does not page the user list again on every call. The
    integration's own bot user ID is kept the same way.
    """

    def __init__(
        self,
        ttl_seconds: float = USER_CACHE_TTL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._ttl = ttl_seconds
        self._clock = clock
        self._users: dict[str, str] | None = None
        self._people: dict[str, dict] | None = None
        self._users_until = 0.0
        self._bot: str | None = None
        self._bot_until = 0.0
        self._lock = asyncio.Lock()

    async def _refresh(self, api: NotionAPI) -> None:
        users: dict[str, str] = {}
        people: dict[str, dict] = {}
        for user in await api.list_users():
            person_email = ((user.get("person") or {}).get("email") or "").strip().lower()
            if person_email:
                users.setdefault(person_email, user["id"])
            people[user["id"]] = {"name": user.get("name") or "", "email": person_email or None}
        self._users = users
        self._people = people
        self._users_until = self._clock() + self._ttl

    async def user_id(self, api: NotionAPI, email: str | None) -> str | None:
        """The Notion user ID for an email, or None when the workspace has no such person."""
        if not email:
            return None
        key = email.strip().lower()
        async with self._lock:
            if self._users is None or self._clock() >= self._users_until:
                await self._refresh(api)
            return self._users.get(key)

    async def person(self, api: NotionAPI, user_id: str) -> dict | None:
        """The person's ``name`` and ``email`` as the workspace shows them, or None.

        ``email`` is None when the user has none or the integration may not see
        emails (its user-email capability is off); the name is still shown.
        """
        async with self._lock:
            if self._people is None or self._clock() >= self._users_until:
                await self._refresh(api)
            return self._people.get(user_id)

    async def bot_id(self, api: NotionAPI) -> str:
        async with self._lock:
            if self._bot is None or self._clock() >= self._bot_until:
                self._bot = await api.bot_user_id()
                self._bot_until = self._clock() + self._ttl
            return self._bot


# --- Connector ----------------------------------------------------------------

UNKNOWN_PAGE_TEXT = "I couldn't open that Notion page."


@dataclass(frozen=True)
class ListItem:
    item_id: str
    at: datetime  # when it was made or last changed; Notion shows whole minutes
    by: str


@dataclass(frozen=True)
class ListItems:
    own_id: str  # the integration's own user, which is who did what an agent did
    items: list[ListItem]


class NotionConnector:
    errors = notion_errors

    def __init__(
        self,
        api: NotionAPI,
        grants: list[NotionDatabaseGrant],
        manifest: Manifest | None = None,
        users: NotionUserCache | None = None,
    ):
        for g in grants:
            missing = g.missing_property_ids()
            if missing:
                raise ConfigError(
                    f"grant '{g.name}': no property ID for {', '.join(missing)}; "
                    "run agentos.check_grants and add its property_ids block"
                )
        self._api = api
        self._grants = {normalize_id(g.id): g for g in grants}
        self.manifest = manifest or load_manifest(MANIFEST_DIR / "notion.yaml")
        self.users = users or NotionUserCache()

    @property
    def name(self) -> str:
        return self.manifest.connector

    @property
    def api(self) -> NotionAPI:
        return self._api

    @property
    def grants(self) -> list[NotionDatabaseGrant]:
        return list(self._grants.values())

    def tools_for_llm(self) -> list[dict]:
        """Tool definitions the LLM may call; requester fields are absent."""
        return [
            self.manifest.tools[name].llm_definition()
            for name in LLM_TOOLS
            if self.manifest.tools[name].offer_to_llm
        ]

    def grant_for(self, database_id: str) -> NotionDatabaseGrant:
        """Return the grant for a database, or raise before any API call."""
        grant = self._grants.get(normalize_id(database_id or ""))
        if grant is None:
            raise GrantDenied("This agent has not been granted access to that Notion database.")
        return grant

    async def read(
        self, tool: str, tool_input: dict, requester_email: str | None = None
    ) -> list[NotionItem]:
        """Run a manifest read tool by name.

        The requester's email comes from the runtime, never from ``tool_input``:
        a requester-scoped tool reads the person the runtime named, whatever the
        model asked for.
        """
        if tool == "search_items":
            query = tool_input.get("query")
            if not isinstance(query, str) or not query.strip():
                raise ConnectorError("search_items needs a non-empty 'query'.")
            return await self.search_items(query.strip())
        if tool == "my_items":
            if not requester_email:
                raise ConnectorError(
                    "I couldn't read your Slack email, so I can't find your items."
                )
            return await self.my_items(requester_email)
        if tool == "get_item":
            return [await self.get_item(tool_input["page_id"])]
        raise ConnectorError(f"Unknown tool '{tool}'.")

    async def read_text(
        self, tool: str, tool_input: dict, requester_email: str | None = None
    ) -> str:
        return _format_items(await self.read(tool, tool_input, requester_email))

    async def search_items(self, query: str) -> list[NotionItem]:
        items: list[NotionItem] = []
        for grant in self.grants:
            pages = await self._api.query_database(
                grant.id, {"property": grant.title_prop_id, "title": {"contains": query}}
            )
            items.extend(self._to_item(grant, p) for p in pages)
        return items

    async def my_items(self, requester_email: str) -> list[NotionItem]:
        user_id = await self._notion_user_id(requester_email)
        if user_id is None:
            raise UnknownRequester(
                "I couldn't match your Slack email to a Notion user, so I can't look up your items."
            )
        items: list[NotionItem] = []
        for grant in self.grants:
            pages = await self._api.query_database(
                grant.id, {"property": grant.requested_by_prop_id, "people": {"contains": user_id}}
            )
            items.extend(self._to_item(grant, p) for p in pages)
        return items

    async def find_item(self, database_id: str, idem_key: str) -> NotionItem | None:
        """The item an earlier attempt created under ``idem_key``, if Notion shows it yet."""
        grant = self.grant_for(database_id)
        existing = await self._api.query_database(
            grant.id, {"property": grant.request_id_prop_id, "rich_text": {"equals": idem_key}}
        )
        return self._to_item(grant, existing[0]) if existing else None

    async def create_item(
        self,
        database_id: str,
        title: str,
        details: str,
        idem_key: str,
        notion_user_id: str | None = None,
        requester_line: str | None = None,
    ) -> NotionItem:
        """Create the page. It does not look for an earlier one: see ``find_item``.

        ``notion_user_id`` fills the requester property. ``requester_line`` is the
        sentence "Requested by <name> via <agent>" that goes into the body when the
        requester has no Notion user. Both come from the runtime, already shown on
        the approval card.
        """
        grant = self.grant_for(database_id)
        if max(len(title), len(details)) > NOTION_TEXT_MAX:
            raise ConnectorError(f"The title or details are over Notion's {NOTION_TEXT_MAX}.")
        properties: dict = {
            grant.title_prop_id: {"title": [{"text": {"content": title}}]},
            grant.request_id_prop_id: {"rich_text": [{"text": {"content": idem_key}}]},
        }
        if notion_user_id:
            properties[grant.requested_by_prop_id] = {"people": [{"id": notion_user_id}]}
        texts = [details] + ([requester_line] if requester_line else [])
        children = [
            {
                "object": "block",
                "type": "paragraph",
                "paragraph": {"rich_text": [{"type": "text", "text": {"content": text}}]},
            }
            for text in texts
        ]
        page = await self._api.create_page(grant.id, properties, children)
        return self._to_item(grant, page)

    async def get_item(self, page_id: str) -> NotionItem:
        """One item of a granted database; see ``resolve_item`` for what is hidden."""
        return (await self._granted_page(page_id))[1]

    async def resolve_item(self, item_ref: str) -> NotionItem:
        """Find the page a link or ID names, and check its database is granted.

        The grant is checked from the page's own parent database before the
        caller may write anything. A page that is not in a granted database
        (or not in a database at all) raises the same ``UnknownItem`` as a page
        that does not exist, so the answer does not say whether it exists.
        """
        page_id = _page_id_from_ref(item_ref)
        if page_id is None:
            raise UnknownItem("I couldn't find a Notion page in that link or ID.")
        grant, item = await self._granted_page(page_id)
        item.database_id = grant.id
        return item

    async def _granted_page(self, page_id: str) -> tuple[NotionDatabaseGrant, NotionItem]:
        grant, page = await self._granted_raw_page(page_id)
        return grant, self._to_item(grant, page)

    async def _list_since(
        self, database_id: str, timestamp: str, since: datetime
    ) -> tuple[NotionDatabaseGrant, str, list[dict]]:
        """A granted list, who we are in Notion now, and the pages whose ``timestamp`` is at or
        after ``since``."""
        grant = self.grant_for(database_id)
        own_id = await self._api.bot_user_id()
        pages = await self._api.query_database(
            grant.id,
            {
                "timestamp": timestamp,
                timestamp: {"on_or_after": since.astimezone(UTC).isoformat()},
            },
        )
        return grant, normalize_id(own_id), pages

    async def changed_items(self, database_id: str, since: datetime) -> ListItems:
        """What was last changed in a granted list at or after ``since``, and by whom. Only the
        author says whether a change is ours: the request ID stays when a person changes an
        agent's item. An item nobody changed since the minute it was made is not there."""
        _, own_id, pages = await self._list_since(database_id, "last_edited_time", since)
        return ListItems(
            own_id,
            [
                ListItem(
                    normalize_id(page["id"]),
                    datetime.fromisoformat(page["last_edited_time"]),
                    normalize_id((page.get("last_edited_by") or {}).get("id") or ""),
                )
                for page in pages
                if page["last_edited_time"] != page["created_time"]
            ],
        )

    async def new_items(self, database_id: str, since: datetime) -> ListItems:
        """What was made in a granted list at or after ``since``, and by whom."""
        grant, own_id, pages = await self._list_since(database_id, "created_time", since)
        people: set[str] | None = None
        items = []
        for page in pages:
            by = normalize_id((page.get("created_by") or {}).get("id") or "")
            if by != own_id and self._request_id(grant, page):
                # An agent made it through a former connection, or a person copied such an item.
                if people is None:
                    users = await self._api.list_users()
                    people = {normalize_id(u["id"]) for u in users if "person" in u}
                by = by if by in people else own_id
            made_at = datetime.fromisoformat(page["created_time"])
            items.append(ListItem(normalize_id(page["id"]), made_at, by))
        return ListItems(own_id, items)

    async def granted_page(self, page_id: str) -> dict:
        """The page object of an item in a granted list; ``UnknownItem`` for any other page."""
        return (await self._granted_raw_page(page_id))[1]

    async def _granted_raw_page(self, page_id: str) -> tuple[NotionDatabaseGrant, dict]:
        try:
            page = await self._api.retrieve_page(page_id)
        except Exception as err:
            if is_unreachable(err):
                raise UnknownItem(UNKNOWN_PAGE_TEXT) from err
            raise
        grant = self._grants.get(normalize_id((page.get("parent") or {}).get("database_id") or ""))
        if grant is None:
            raise UnknownItem(UNKNOWN_PAGE_TEXT)
        if page.get("in_trash") or page.get("archived"):
            raise UnknownItem("The item was moved to the trash.")
        return grant, page

    async def assignee_user_id(self, page_id: str) -> str | None:
        """The first person in the grant's assignee property, or None.

        None when the grant maps no assignee property or the property is empty.
        The page must sit in a granted database, the same check as any write target.
        """
        grant, page = await self._granted_raw_page(page_id)
        if not grant.assignee_prop_id:
            return None
        prop = next(
            (
                p
                for p in (page.get("properties") or {}).values()
                if isinstance(p, dict) and p.get("id") == grant.assignee_prop_id
            ),
            {},
        )
        people = prop.get("people") or []
        return people[0]["id"] if people else None

    async def find_comment(self, page_id: str, idem_key: str) -> str | None:
        """The ID of the comment an earlier attempt made under ``idem_key``, if visible.

        Only comments written by this integration count, and the whole reference must
        match: anyone else's comment that quotes the reference proves nothing.
        """
        bot = await self.users.bot_id(self._api)
        for comment in await self._api.list_comments(page_id):
            if (comment.get("created_by") or {}).get("id") != bot:
                continue
            if carries_comment_ref(_plain(comment.get("rich_text", [])), idem_key):
                return comment["id"]
        return None

    async def create_comment(
        self,
        page_id: str,
        text: str,
        idem_key: str,
        agent_name: str,
        mention_user_id: str | None = None,
    ) -> str:
        """Add the comment, ending with the agent's name and the key's reference.

        With ``mention_user_id`` the comment opens with a mention of that Notion
        user; the reference still ends the text, so a retry finds it the same way.
        """
        body = f"{text}\n\n— {agent_name[:SIGNATURE_NAME_MAX]}, {comment_ref(idem_key)}"
        # A real mention renders as the user's name and the API puts a space before
        # the text that follows it; that space counts against Notion's limit too.
        size = len(body) + (1 if mention_user_id else 0)
        if size > NOTION_TEXT_MAX:
            raise ConnectorError(
                f"The comment is {size} characters with its signature; "
                f"Notion allows {NOTION_TEXT_MAX}."
            )
        created = await self._api.create_comment(page_id, body, mention_user_id=mention_user_id)
        return created["id"]

    async def find_write(self, kind: str, target: str, idem_key: str) -> NotionItem | str | None:
        """The marker lookup of a write kind: what an earlier attempt made under
        ``idem_key``, if Notion shows it yet. The reconcile lookup is the same one.
        """
        if kind == "create_item":
            return await self.find_item(target, idem_key)
        if kind == "add_comment":
            return await self.find_comment(target, idem_key)
        raise ConnectorError(f"Unknown write kind '{kind}'.")

    async def write(
        self,
        kind: str,
        target: str,
        payload: dict,
        idem_key: str,
        *,
        agent_name: str,
        requester: dict | None = None,
    ) -> NotionItem | str:
        """Make the write of ``kind``, marked so ``find_write`` can find it again.

        It does not look for an earlier one: the write activity orders find and
        write behind its lease. ``payload`` is the approved revision; ``requester``
        is who asked, as the runtime resolved them for Notion.
        """
        if kind == "create_item":
            requester = requester or {}
            return await self.create_item(
                target,
                payload["title"],
                payload["details"],
                idem_key,
                notion_user_id=requester.get("notion_user_id"),
                requester_line=requester.get("line"),
            )
        if kind == "add_comment":
            text, mention = nudge_comment_text(payload)
            return await self.create_comment(
                target, text, idem_key, agent_name, mention_user_id=mention
            )
        raise ConnectorError(f"Unknown write kind '{kind}'.")

    def bulk_priority(self) -> AbstractContextManager[None]:
        """Bulk reads (polling, indexing) queue behind interactive requests."""
        return bulk_priority()

    async def _notion_user_id(self, email: str | None) -> str | None:
        return await self.users.user_id(self._api, email)

    @staticmethod
    def _request_id(grant: NotionDatabaseGrant, page: dict) -> str:
        """The key ``create_item`` leaves on what an agent makes; empty on anything else."""
        for prop in (page.get("properties") or {}).values():
            if isinstance(prop, dict) and prop.get("id") == grant.request_id_prop_id:
                return _plain(prop.get("rich_text") or [])
        return ""

    @staticmethod
    def _to_item(grant: NotionDatabaseGrant, page: dict) -> NotionItem:
        by_id = {
            p.get("id"): p for p in (page.get("properties") or {}).values() if isinstance(p, dict)
        }
        title = _plain((by_id.get(grant.title_prop_id) or {}).get("title", []))
        status_prop = by_id.get(grant.status_prop_id) or {}
        status_val = status_prop.get("status") or status_prop.get("select")
        status = status_val.get("name") if isinstance(status_val, dict) else None
        return NotionItem(page_id=page["id"], url=page.get("url", ""), title=title, status=status)
