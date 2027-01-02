"""What work that starts by an event looks at: for each kind of ``triggers.KINDS``, what is new in
its source, and what one such thing says now.

The pass (``trigger_events``) and the run (``trigger_runs``) only go through ``SOURCES``, so
another kind is an entry here and in ``KINDS``. Every look goes back further than the last one
ended, for what a system shows late (a folder is listed whole); what was seen before is stored
once by its name (``trigger_watches``), so seeing it again starts nothing.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from agentos.connectors.base import Connector
from agentos.connectors.drive import DOC_APP_PROPERTY_KEY, DriveConnector
from agentos.connectors.notion import ListItem, ListItems, NotionConnector
from agentos.hidden_text import mark_hidden
from agentos.knowledge.notion_text import read_page
from agentos.tenants import TenantRuntime
from agentos.trigger_watches import Look, Seen
from agentos.triggers import TriggerWhen, plain_id

LOOK_BACK = timedelta(minutes=10)
# A changed item counts once nobody has changed it for this long.
QUIET = timedelta(minutes=5)
# How long after ``QUIET`` a look asked for by a change comes: clocks and Notion's times differ.
QUIET_SPARE = timedelta(seconds=30)
ITEM_CHARS = 4_000  # of one thing, that a run reads


@dataclass(frozen=True)
class Found:
    seen: list[Seen]
    own_ids: frozenset[str] = frozenset()  # who we are in the source, if it names authors


@dataclass(frozen=True)
class Reading:
    text: str  # what people wrote, not escaped
    link: str = ""


@dataclass(frozen=True)
class Source:
    """``look`` gets the connector with the agent's grants, the source's ID, the look and when it
    began. ``read`` gets the ID that ``thing_of`` takes from a ``Seen.item``; a thing that is
    gone or not granted raises ``UnknownItem`` or ``GrantDenied``."""

    look: Callable[[Connector, str, Look, datetime], Awaitable[Found]]
    read: Callable[[Connector, str, str], Awaitable[Reading]]
    # The read a run's audit names, and what that read calls the ID.
    tool: str
    id_name: str
    # The connection that says who we are: a look during which it changes is made again.
    connection: Callable[[TenantRuntime], object] = lambda runtime: None


def _at(thing: str, at: datetime) -> str:
    """Names a thing that counts again each time it changes."""
    return f"{thing}:{at.astimezone(UTC).isoformat()}"


def looks_wanted(list_id: str, now: datetime) -> dict[str, datetime]:
    """When to look, by ``TriggerWhen.sha256``, after Notion said something in this list
    changed: for new items at once, for changed ones when it has been quiet."""
    after = {"notion_new": now, "notion_changed": now + QUIET + QUIET_SPARE}
    return {TriggerWhen(kind, plain_id(list_id)).sha256: at for kind, at in after.items()}


def thing_of(item: str) -> str:
    return item.partition(":")[0]


def _by_author(look: Look, found: ListItems, name: Callable[[ListItem], str]) -> Found:
    ours = look.own_ids | {found.own_id}
    return Found(
        [Seen(name(i), i.at >= look.since and i.by not in ours) for i in found.items],
        frozenset({found.own_id}),
    )


async def _new_items(reader: Connector, source: str, look: Look, now: datetime) -> Found:
    assert isinstance(reader, NotionConnector)
    found = await reader.new_items(source, look.cursor - LOOK_BACK)
    return _by_author(look, found, lambda i: i.item_id)


async def _changed_items(reader: Connector, source: str, look: Look, now: datetime) -> Found:
    """The last look left out what had changed less than ``QUIET`` before it."""
    assert isinstance(reader, NotionConnector)
    found = await reader.changed_items(source, look.cursor - QUIET - LOOK_BACK)
    quiet = ListItems(found.own_id, [i for i in found.items if i.at <= now - QUIET])
    return _by_author(look, quiet, lambda i: _at(i.item_id, i.at))


async def _read_item(reader: Connector, source: str, thing: str) -> Reading:
    assert isinstance(reader, NotionConnector)
    page = await reader.granted_page(thing)
    read = await read_page(reader.api, thing, page, enough=ITEM_CHARS)
    return Reading("\n".join([read.title or "Untitled", *(b.text for b in read.blocks)]), read.url)


async def _answers(reader: Connector, source: str, look: Look, now: datetime) -> Found:
    """Agents answer no form, so none is ours."""
    assert isinstance(reader, DriveConnector)
    sent = await reader.answer_times(source, look.cursor - LOOK_BACK)
    return Found([Seen(_at(answer, at), at >= look.since) for answer, at in sent.items()])


async def _read_answer(reader: Connector, source: str, thing: str) -> Reading:
    assert isinstance(reader, DriveConnector)
    return Reading(await reader.answer(source, thing))


async def _new_files(reader: Connector, source: str, look: Look, now: datetime) -> Found:
    """A file has no time at which it came into its folder. So the first look, the one whose
    cursor is still ``since``, goes by when a file was made, and a later one takes every file it
    has not seen. A file that carries our mark is our own copy of a template."""
    assert isinstance(reader, DriveConnector)
    first = look.cursor == look.since
    return Found(
        [
            Seen(
                f.id,
                DOC_APP_PROPERTY_KEY not in f.app_properties
                and (not first or f.created >= look.since),
            )
            for f in await reader.folder_files(source)
        ]
    )


async def _read_file(reader: Connector, source: str, thing: str) -> Reading:
    assert isinstance(reader, DriveConnector)
    file, text = await reader.granted_file_text(thing)
    if text is None:
        text = (
            f"Type: {file.mime_type}\n"
            "The agent can't read what is in this file. Only its name, type and link are known."
        )
    return Reading(mark_hidden(f"{file.name}\n{text}"), file.web_view_link)


def _notion_api(runtime: TenantRuntime) -> object:
    return runtime.notion_api


SOURCES = {
    "notion_new": Source(_new_items, _read_item, "get_item", "page_id", _notion_api),
    "notion_changed": Source(_changed_items, _read_item, "get_item", "page_id", _notion_api),
    "form_answer": Source(_answers, _read_answer, "read_form_responses", "response_id"),
    "drive_file": Source(_new_files, _read_file, "read_file", "file_id"),
}
