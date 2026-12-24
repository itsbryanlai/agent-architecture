"""Request lists: a Notion database where an agent files requests and watches them.

An agent needs to know which column holds the title, the status, who asked and its own
reference (``NotionDatabaseGrant``). A person never types that: ``read_columns`` works it out
from the database's columns, by their type and then their name. What it cannot tell it asks
(``ListQuestion``), and what is not there it names (``ListPlan.missing``). It never guesses
between two columns.

``RequestLists`` does the Notion part with the workspace's own connection. It is the only code
that writes a schema, and it does two things, each on a person's click:

* ``add_columns`` adds the missing columns the person said yes to by name. It never renames,
  changes or deletes one: a new column takes a name the list does not use yet. The columns are
  read again first, so a repeat adds nothing, and a lost answer is settled by reading.
* ``create`` makes a new list under a page, once. The key is claimed in ``external_writes``
  before the request, and the list carries an opaque marker in its description. When the
  answer is lost, or a later click takes over, the list is looked for by its marker under that
  page before anything is created.

Roles, the person's own choice of page or list, and the grant itself are ``ControlPlane``'s.
Notion's refusals become ``RequestListRefused`` with the next step in plain words; a failure
that may pass is ``GrantCheckUnavailable``. Column names are never logged.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from agentos import ids
from agentos.config import ConfigError, NotionDatabaseGrant
from agentos.connectors.notion import NotionAPI, check_grant
from agentos.grant_checker import (
    GrantCheckUnavailable,
    NotionFor,
    is_transient,
    resolve_notion,
)
from agentos.stores import ExternalWriteStore

log = logging.getLogger("agentos.request_lists")

TITLE_MAX = 100
# Outlasts one create request with its wait for the integration's allowance.
CREATE_LEASE_SECONDS = 60
# How often, and how far apart, a list that may exist is looked for before creating another.
LOOK_TRIES = 3
LOOK_INTERVAL_SECONDS = 1.0

STATUS_COLUMN = {
    "status": {
        "options": [
            {"name": "Not started", "group": "To-do"},
            {"name": "In progress", "group": "In progress"},
            {"name": "Done", "group": "Complete"},
        ]
    }
}
# What is added for a role a list has no column for: its name and its Notion property.
ROLE_COLUMNS: dict[str, tuple[str, dict]] = {
    "status": ("Status", STATUS_COLUMN),
    "requested_by": ("Requested by", {"people": {}}),
    "request_id": ("Agent request ID", {"rich_text": {}}),
}
NEW_LIST_COLUMNS: dict[str, dict] = {
    "Name": {"title": {}},
    "Status": STATUS_COLUMN,
    "Requested by": {"people": {}},
    "Assignee": {"people": {}},
    "Priority": {"select": {"options": [{"name": n} for n in ("High", "Medium", "Low")]}},
    # No prefix: Notion refuses one that another list of the workspace already uses.
    "Reference": {"unique_id": {"prefix": None}},
    "Agent request ID": {"rich_text": {}},
}

# The names that say what a column is for, when its type fits more than one.
_NAMES = {
    "status": {"status", "state", "stage", "progress"},
    "requested_by": {"requested by", "requester", "requestor", "asked by", "submitted by"},
    "assignee": {"assignee", "assigned to", "owner", "responsible"},
    "request_id": {"agent request id"},
}

NO_COLUMN = ""  # the answer "none of these" to a question about a column

NOT_CONNECTED = "Notion isn't connected for this workspace. An admin can connect it in Settings."
LIST_NOT_SHARED = (
    "This list isn't shared with the app. Open it in Notion, choose ••• > Connections, add the "
    "app, then try again."
)
PAGE_NOT_SHARED = (
    "This page isn't shared with the app. Open it in Notion, choose ••• > Connections, add the "
    "app, then try again."
)
MAY_NOT_ADD = (
    "The app may not add content in Notion. Ask an admin to allow the connection to insert and "
    "update content in Notion's integration settings, then try again."
)
NOT_ACCEPTED = "Notion did not accept this. Check the page or list in Notion, then try again."
UNREACHABLE = "Couldn't reach Notion just now. Try again in a minute."


class RequestListRefused(Exception):
    """A request list could not be used, changed or made. The message says what to do."""


@dataclass(frozen=True)
class ListQuestion:
    """Something only a person can say about a list. ``role`` is what the answer is for:
    ``status``, ``requested_by``, ``assignee`` or ``finished``."""

    role: str
    text: str
    options: tuple[str, ...]
    # "None of these" is an answer (``NO_COLUMN``).
    may_be_none: bool = False
    # Several of the options may be chosen.
    several: bool = False


@dataclass(frozen=True)
class ListPlan:
    """How an agent would use a list: the column for each role by name, what is missing and
    what has to be asked. ``in_use`` is True once the draft holds the grant."""

    database: str
    title: str
    columns: dict[str, str] = field(default_factory=dict)
    finished: tuple[str, ...] = ()
    missing: tuple[str, ...] = ()
    questions: tuple[ListQuestion, ...] = ()
    in_use: bool = False

    @property
    def ready(self) -> bool:
        return not self.missing and not self.questions

    def in_words(self) -> list[str]:
        return mapping_words(
            self.columns.get("status", ""),
            self.finished,
            self.columns.get("requested_by", ""),
            self.columns.get("assignee", ""),
        )


# What a person answered: a column name (or ``NO_COLUMN``) per role, and the finished options.
Answers = Mapping[str, str | list[str]]


def mapping_words(
    status: str, finished: list[str] | tuple[str, ...], requested_by: str, assignee: str = ""
) -> list[str]:
    """The mapping as sentences for a person, leaving out what is not known."""
    lines = []
    if status and finished:
        lines.append(f"{status}: finished when {' or '.join(finished)}")
    if requested_by:
        lines.append(f"Who asked: {requested_by}")
    if assignee:
        lines.append(f"Who does the work: {assignee}")
    return lines


def _plain(name: str) -> str:
    """A column name for comparing: no case, no outer space, no number added at the end."""
    return re.sub(r"\s+\d+$", "", name.strip().casefold())


def _named(role: str, columns: list[str]) -> list[str]:
    return [c for c in columns if _plain(c) in _NAMES[role]]


def _free_name(name: str, schema: Mapping[str, dict]) -> str:
    """``name``, or the first ``name N`` no column has: adding a name a list already uses
    would change that column."""
    taken = {c.strip().casefold() for c in schema}
    candidate, n = name, 2
    while candidate.casefold() in taken:
        candidate, n = f"{name} {n}", n + 1
    return candidate


def _answer(answers: Answers, role: str, options: list[str]) -> str | None:
    """The column answered for a role, ``NO_COLUMN``, or None when it was not asked."""
    given = answers.get(role)
    if given is None or given == NO_COLUMN:
        return given
    if not isinstance(given, str) or given not in options:
        raise RequestListRefused("Choose from the columns this list has now.")
    return given


def _settle(role: str, columns: list[str], answers: Answers, by_type: bool) -> tuple[str, bool]:
    """The column for a role and whether to ask: an answer, else the one so named, else (with
    ``by_type``) the only one of its type. Nothing found and nothing to ask is missing."""
    given = _answer(answers, role, columns)
    if given:
        return given, False
    named = _named(role, columns)
    if len(named) == 1:
        return named[0], False
    if by_type and len(columns) == 1 and given is None:
        return columns[0], False
    return "", bool(columns) and given is None


def read_columns(
    database: str, title: str, schema: Mapping[str, dict], answers: Answers | None = None
) -> ListPlan:
    """What each column of a list is for, as far as its columns and the answers say."""
    answers = answers or {}

    def of_type(*types: str) -> list[str]:
        return [name for name, prop in schema.items() if prop["type"] in types]

    questions: list[ListQuestion] = []
    columns: dict[str, str] = {}
    titles = of_type("title")
    if not titles:
        raise RequestListRefused(NOT_ACCEPTED)
    columns["title"] = titles[0]

    statuses = of_type("status")
    # A select may be anything (a priority, a team), so only its name or a person says it is
    # the status. One with no options has nothing that could mean finished.
    choices = statuses or [c for c in of_type("select") if schema[c]["options"]]
    status, ask = _settle("status", choices, answers, by_type=bool(statuses))
    if ask:
        text = "Which column says how far a request is?"
        questions.append(ListQuestion("status", text, tuple(choices), may_be_none=True))
    finished: list[str] = []
    if status:
        columns["status"] = status
        options = schema[status]["options"]
        given = answers.get("finished")
        if given:
            finished = [given] if isinstance(given, str) else list(given)
            if not set(finished) <= set(options):
                raise RequestListRefused(f"Choose from the options {status} has now.")
        else:
            finished = list(schema[status].get("complete", []))
        if not finished:
            text = f"Which options of {status} mean a request is finished?"
            questions.append(ListQuestion("finished", text, tuple(options), several=True))

    people = of_type("people")
    workers = _named("assignee", people)
    askers = [c for c in people if c not in workers]
    requester, ask = _settle("requested_by", askers, answers, by_type=True)
    if ask:
        text = "Which column says who asked?"
        questions.append(ListQuestion("requested_by", text, tuple(askers), may_be_none=True))
    if requester:
        columns["requested_by"] = requester
    unsure = ask or "requested_by" in answers
    others = [c for c in people if c != requester]
    assignee, unclear = _settle("assignee", others, answers, by_type=False)
    if assignee:
        columns["assignee"] = assignee
    elif unclear and unsure:
        # Optional, so it is asked only when the people columns had to be asked about anyway.
        text = "Which column says who does the work?"
        questions.append(ListQuestion("assignee", text, tuple(others), may_be_none=True))

    own = _named("request_id", of_type("rich_text"))
    if own:
        columns["request_id"] = own[0]

    asked = {q.role for q in questions}
    missing = tuple(
        _free_name(name, schema)
        for role, (name, _) in ROLE_COLUMNS.items()
        if role not in columns and role not in asked
    )
    return ListPlan(database, title, columns, tuple(finished), missing, tuple(questions))


def _grant(plan: ListPlan, schema: Mapping[str, dict]) -> NotionDatabaseGrant:
    columns = plan.columns
    assignee = columns.get("assignee", "")
    return NotionDatabaseGrant(
        id=plan.database,
        name=plan.title,
        title_prop=columns["title"],
        status_prop=columns["status"],
        done_values=list(plan.finished),
        requested_by_prop=columns["requested_by"],
        request_id_prop=columns["request_id"],
        title_prop_id=schema[columns["title"]]["id"],
        status_prop_id=schema[columns["status"]]["id"],
        requested_by_prop_id=schema[columns["requested_by"]]["id"],
        request_id_prop_id=schema[columns["request_id"]]["id"],
        assignee_prop=assignee,
        assignee_prop_id=schema[assignee]["id"] if assignee else None,
    )


def clean_title(title: str) -> str:
    """A list's title as it is stored, or ``RequestListRefused``."""
    title = " ".join(title.split())
    if not title:
        raise RequestListRefused("Give the list a title.")
    if len(title) > TITLE_MAX:
        raise RequestListRefused(f"Use a title of at most {TITLE_MAX} characters.")
    return title


def _description(marker: str) -> str:
    return f"Requests filed by the agent. Keep this line, the app finds the list by it: {marker}"


def _text(rich: list[dict]) -> str:
    return "".join(t.get("plain_text") or t.get("text", {}).get("content", "") for t in rich)


class RequestLists:
    """The Notion side of request lists, with each tenant's own connection."""

    def __init__(
        self,
        api_for: NotionFor,
        writes: ExternalWriteStore,
        look_interval: float = LOOK_INTERVAL_SECONDS,
    ):
        self._api_for = api_for
        self._writes = writes
        self._look_interval = look_interval

    @asynccontextmanager
    async def _notion(
        self, tenant_id: str, not_shared: str, writing: bool = True
    ) -> AsyncIterator[NotionAPI]:
        """The tenant's client; what Notion refuses inside becomes words for a person."""
        try:
            api = await resolve_notion(self._api_for, tenant_id)
        except ConfigError as err:
            log.warning("tenant_id=%s no Notion client error_type=ConfigError", tenant_id)
            raise RequestListRefused(NOT_CONNECTED) from err
        try:
            yield api
        except Exception as err:
            status = getattr(err, "status", None)
            transient = is_transient(err)
            if not transient and not isinstance(status, int):
                raise
            log.warning(
                "tenant_id=%s request list call failed error_type=%s status=%s",
                tenant_id,
                type(err).__name__,
                status,
            )
            if transient:
                raise GrantCheckUnavailable(UNREACHABLE) from err
            if status == 401:
                raise RequestListRefused(NOT_CONNECTED) from err
            texts = {404: not_shared, 403: MAY_NOT_ADD if writing else not_shared}
            raise RequestListRefused(texts.get(status, NOT_ACCEPTED)) from err

    async def plan(
        self, tenant_id: str, database: str, answers: Answers | None = None
    ) -> tuple[ListPlan, NotionDatabaseGrant | None]:
        """How an agent would use the list, and the grant when nothing is open. Reads only."""
        async with self._notion(tenant_id, LIST_NOT_SHARED, writing=False) as api:
            found = await api.retrieve_database(database)
            if found.get("in_trash"):
                raise RequestListRefused(
                    "This list is in Notion's trash. Restore it there, or use another one."
                )
            sources = found.get("data_sources") or []
            # The name people see is the data source's, when the list has just one.
            shown = sources[0].get("name", "") if len(sources) == 1 else ""
            title = (shown or _text(found.get("title", []))).strip() or "Untitled list"
            schema = await api.retrieve_schema(database)
            plan = read_columns(database, title, schema, answers)
            if not plan.ready:
                return plan, None
            grant = _grant(plan, schema)
            if (await check_grant(api, grant, require_ids=True)).problems:
                raise RequestListRefused("The list's columns just changed. Try again.")
            return plan, grant

    async def add_columns(
        self, tenant_id: str, database: str, confirmed: list[str], answers: Answers | None = None
    ) -> None:
        """Add the columns the list lacks, all of them named in ``confirmed``.

        The list is read again first: what is there by now is not added. Two requests at once
        send the same names, which Notion keeps as one column each.
        """
        plan, _ = await self.plan(tenant_id, database, answers)
        if plan.questions:
            raise RequestListRefused("Answer the questions about this list first.")
        if not plan.missing:
            return
        if not set(plan.missing) <= set(confirmed):
            raise RequestListRefused(
                f"Confirm the columns to add first: {', '.join(plan.missing)}."
            )
        by_name = {_plain(name): prop for name, prop in ROLE_COLUMNS.values()}
        async with self._notion(tenant_id, LIST_NOT_SHARED) as api:
            try:
                await api.add_properties(
                    database, {name: by_name[_plain(name)] for name in plan.missing}
                )
            except Exception as err:
                if not is_transient(err):
                    raise
                # The answer was lost: the list itself says whether they were added.
                if not set(plan.missing) <= set(await api.retrieve_schema(database)):
                    raise

    async def create(self, tenant_id: str, agent_id: str, page_id: str, title: str) -> str:
        """Make the list under the page, once, and return its database ID. A repeat of the
        same title under the same page for the agent returns the one already made."""
        key = ids.request_list_key(tenant_id, agent_id, page_id, title)
        marker = ids.request_list_marker(tenant_id, key)
        busy = RequestListRefused("This list is being created. Wait a minute, then try again.")
        async with self._notion(tenant_id, PAGE_NOT_SHARED) as api:
            claim = await self._writes.claim(tenant_id, key, CREATE_LEASE_SECONDS)
            if claim.status == "done":
                assert claim.result_ref is not None
                return claim.result_ref
            if claim.status == "busy":
                raise busy
            try:
                made = await self._look(api, page_id, title, marker) if claim.issued else None
                if made is None:
                    if not await self._writes.mark_issued(
                        tenant_id, key, claim.token, CREATE_LEASE_SECONDS
                    ):
                        raise busy
                    made = await self._send(api, page_id, title, marker)
                stored = await self._writes.complete(tenant_id, key, claim.token, made)
                if stored is None:
                    raise busy
                return stored
            except Exception:
                # The next try need not wait for the lease; the mark stays, so it looks first.
                await self._writes.release(tenant_id, key, claim.token)
                raise

    async def _send(self, api: NotionAPI, page_id: str, title: str, marker: str) -> str:
        try:
            return await api.create_database(page_id, title, _description(marker), NEW_LIST_COLUMNS)
        except Exception as err:
            if not is_transient(err):
                raise
            made = await self._look(api, page_id, title, marker)
            if made is None:
                raise
            return made

    async def _look(self, api: NotionAPI, page_id: str, title: str, marker: str) -> str | None:
        """The database under the page that carries the marker, tried a few times because a
        new one can take a moment to show."""
        for look in range(LOOK_TRIES):
            if look:
                await asyncio.sleep(self._look_interval)
            blocks = [
                b for b in await api.list_child_blocks(page_id) if b.get("type") == "child_database"
            ]
            # The likely one first: each other list under the page costs a read.
            blocks.sort(key=lambda b: b.get("child_database", {}).get("title") != title)
            for block in blocks:
                try:
                    found = await api.retrieve_database(block["id"])
                except Exception as err:
                    if getattr(err, "status", None) in (400, 403, 404):
                        continue  # a linked view, or a list the app may not see
                    raise
                if marker in _text(found.get("description", [])):
                    return block["id"]
        return None
