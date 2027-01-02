"""The deployment's Google service account and the tenant accounts it manages (D-45).

One deployment service account — its JSON key is a deployment secret in the settings,
never stored per tenant — creates each tenant's own service account in the project
(``projects.serviceAccounts.create``; a 409 finds the account a retried connect already
made, and a 409 whose get answers 404 is a delete still propagating), deletes it by its
stored email on disconnect or uninstall, mints short-lived access tokens for it through
the IAM Credentials API (``generateAccessToken``), and lists the first 100 items it can
see (``files.list`` with ``sharedWithMe`` plus the shared drives it is a member of; names,
IDs and links only, never content). Tenant isolation is by identity: whatever the
tenant's account can see is the tenant's.

The real client speaks through google-auth's ``AuthorizedSession``: the deployment
credentials refresh themselves through the same session, so one mocked transport covers
the whole flow in a test. The session is synchronous, so every call runs in a worker
thread. One lock keeps the IAM calls (create, delete, token mint) from sharing the
deployment session at once; Drive lists page on a session of their own per call, so one
tenant's list never waits on another's. ``session`` and ``clock`` let a test supply a
mocked transport and a fixed time.

The knowledge read surface (D-46) lists a folder's children, gets a file's metadata
(parents included), exports a Doc/Sheet/Slides as text, and reads a shared drive's root
(``drives.get``) and its children (a drive-scoped ``files.list``). A 403 carries the
body's reason, so ``drive_errors`` can tell a quota wave from a disabled API from lost
sharing. The comment write surface (D-47) lists a file's comments (paged, each with
whether the tenant's account wrote it) and posts a comment as that account.

The section write surface (D-50) reads a Doc's structure (``documents.get``: its
revisionId, title and body paragraphs with their named styles and UTF-16 indices, plus the
index ranges of tables and inline images) and replaces a section's content in one
``documents.batchUpdate`` carrying ``writeControl.requiredRevisionId``: it inserts the new
text first at the section's first content paragraph (so the new paragraphs take its NORMAL
style), then deletes the shifted old range, normalising an empty section's inserted range to
NORMAL_TEXT; a Doc that moved since the read answers 400 ``revision_mismatch``.

The fake keeps the accounts and what is shared with each, and carries the failure
injections in one place: ``fail_after_write`` (the response is lost after the effect),
``hang_after_write`` (a second attempt overlaps the first), ``delay_visibility`` (a
comment or appended row stays out of the next searches), ``hang_next_sheet_read``, ``hang_next_doc_read``,
``fail_next_list``, ``fail_next_delete``, and the Drive tree's ``fail_next_get``/
``fail_next_export``/``fail_next_children`` and the lasting ``fail_get_for``/
``fail_export_for``/``fail_children_for``.
"""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import json
import logging
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple, Protocol
from urllib.parse import quote

import requests
from google.auth.exceptions import RefreshError, TransportError
from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

from agentos.connectors.google_calendar import (
    TASK_PROPERTY,
    Busy,
    CalendarError,
    CalendarEvent,
    CalendarInfo,
    DeletedEvent,
    EventPage,
    NewEvent,
    parse_busy,
    parse_event,
    parse_found,
)
from agentos.connectors.google_forms import (
    FormAnswer,
    GoogleForm,
    parse_answer,
    parse_form,
)
from agentos.connectors.google_slides import (
    SLIDES,
    DeckRead,
    Slide,
    SlideElement,
    deck_template_text,
    parse_slides,
)
from agentos.connectors.notion import Hang
from agentos.usage import utcnow

log = logging.getLogger("agentos.google_iam")

IAM = "https://iam.googleapis.com/v1"
IAM_CREDENTIALS = "https://iamcredentials.googleapis.com/v1"
DRIVE = "https://www.googleapis.com/drive/v3"
SHEETS = "https://sheets.googleapis.com/v4"
DOCS = "https://docs.googleapis.com/v1"
SLIDES_API = "https://slides.googleapis.com/v1"
FORMS = "https://forms.googleapis.com/v1"
# The most answers Google gives on one page.
FORM_PAGE_SIZE = 5000
CALENDAR = "https://www.googleapis.com/calendar/v3"
CLOUD_PLATFORM = "https://www.googleapis.com/auth/cloud-platform"
# The agent's own Google user (D-53): its stored refresh token is traded here for an access
# token, and revoked here when the connection is replaced or removed.
OAUTH_TOKEN_URL = "https://oauth2.googleapis.com/token"
OAUTH_REVOKE_URL = "https://oauth2.googleapis.com/revoke"
# The deployment-created accounts end like this; any other address is an agent user, whose
# connection (row and credential) is read on every call.
SERVICE_ACCOUNT_SUFFIX = ".iam.gserviceaccount.com"

# Google's native mime types. Only Docs, Sheets and Slides export to text; a folder is
# walked, and anything else is skipped and counted by the indexer.
MIME_FOLDER = "application/vnd.google-apps.folder"
MIME_DOC = "application/vnd.google-apps.document"
MIME_SHEET = "application/vnd.google-apps.spreadsheet"
MIME_SLIDES = "application/vnd.google-apps.presentation"
EXPORTABLE = (MIME_DOC, MIME_SHEET, MIME_SLIDES)
# What a template can be, with the file type its grant names.
TEMPLATE_MIMES = {MIME_DOC: "", MIME_SLIDES: SLIDES}
# The full Drive scope: the comment write (D-47) needs it, and it covers every read too
# (the Sheets tab export included). One constant, so a minted token serves reads and writes.
DRIVE_SCOPES = ("https://www.googleapis.com/auth/drive",)
# Reading and changing events, and asking when a calendar is free. Nothing else of Calendar.
CALENDAR_SCOPES = (
    "https://www.googleapis.com/auth/calendar.events",
    "https://www.googleapis.com/auth/calendar.freebusy",
)
# Every call names its connector, and the connector names the scopes of its tokens.
DRIVE_CONNECTOR = "drive"
CALENDAR_CONNECTOR = "calendar"
SCOPES = {DRIVE_CONNECTOR: DRIVE_SCOPES, CALENDAR_CONNECTOR: CALENDAR_SCOPES}
TOKEN_LIFETIME = "3600s"
# A cached token is reused until this close to its expiry, then minted again.
TOKEN_MARGIN = timedelta(seconds=60)
REQUEST_TIMEOUT = 30
# Create and delete run under the caller's unit-of-work lock, holding a pool connection:
# they get a short timeout of their own.
IAM_TIMEOUT = 10
# The settings page lists at most this many items, files and shared drives together.
LIST_CAP = 100
DISPLAY_NAME = "AgentOS agent account"

# What a failed Google call means in plain words, for the settings page and the
# console's error page. The store keeps the code; the words live here once.
PROBLEM_TEXT = {
    "invalid_key": "The deployment's Google service-account key is not accepted "
    "(GOOGLE_SERVICE_ACCOUNT_KEY).",
    "permission_denied": "Google refused the request: the deployment service account is "
    "missing a role on the project.",
    "refused": "Google refused the request.",
    "not_found": "Google could not find the account or the project.",
    "rate_limited": "Google is rate-limiting the requests. Try again in a moment.",
    "unavailable": "Google could not be reached. Try again.",
    "view_only": "The agent can only view this document. Share it with the agent's address as "
    "Editor.",
    "recently_deleted": "Google is still removing this workspace's previous Drive account; "
    "try Connect again in a few minutes.",
    "reconnect_needed": "The agent's Google account needs to sign in again: an admin can do it "
    "on Settings.",
    "oauth_client_rejected": "Google does not accept this deployment's sign-in client: "
    "ask whoever runs it to check the Google sign-in setup.",
    "not_configured": "Signing in as the agent's Google account is not set up on this "
    "deployment: ask whoever runs it to set the Google sign-in.",
}
# A Drive refusal is the tenant account's access, not the deployment account's role.
DRIVE_REFUSED_TEXT = (
    "Google refused this account's access: sharing with its address was removed, "
    "or the Drive API is not enabled on the project."
)

# A 403's body reason says which refusal it is. Quota refusals pass on their own (retry
# like a 429); a disabled API is a lasting misconfiguration (failed, rows kept); any other
# reason (insufficientFilePermissions, forbidden, none) is lost sharing — gone.
DRIVE_QUOTA_REASONS = frozenset({"userRateLimitExceeded", "rateLimitExceeded", "quotaExceeded"})
DRIVE_DISABLED_REASONS = frozenset({"SERVICE_DISABLED", "accessNotConfigured"})


def view_only_error(email: str, *, suggestions: bool) -> GoogleError:
    """A Doc the account may only view, with what to do: share it with its address.

    ``suggestions`` is a read made to suggest an edit, for which Commenter is enough."""
    role = (
        "as Commenter or Editor." if suggestions else "as Editor (Commenter for suggestions only)."
    )
    return GoogleError(
        "view_only",
        f"The agent can only view this document. Ask its owner to share it with {email} {role}",
    )


# The Slides or the Forms API is not switched on. Drive and Docs work without them, so the
# connection is not broken.
API_OFF = "api_off"


def view_only_deck_error(email: str) -> GoogleError:
    return GoogleError(
        "view_only",
        f"The agent can only view this deck. Ask its owner to share it with {email} as Editor.",
    )


def _switched_apart(url: str) -> str:
    """The name of an API that is switched on apart from Drive's own. Empty for any other."""
    names = {SLIDES_API: "Google Slides", FORMS: "Google Forms"}
    return next((name for start, name in names.items() if url.startswith(start)), "")


def _text_file_url(file_id: str, file_type: str) -> str:
    """Where Google serves the text of a Doc, or of a deck (``SLIDES``)."""
    kind = f"{SLIDES_API}/presentations" if file_type == SLIDES else f"{DOCS}/documents"
    return f"{kind}/{quote(file_id, safe='')}"


def problem_text(code: str | None) -> str:
    """The plain words for a stored error code; an unknown code still reads as a problem."""
    return PROBLEM_TEXT.get(code or "", "Google Drive reported a problem.")


class GoogleError(Exception):
    """A Google call failed. ``code`` is the short class the row stores and the page
    words; the message is the plain words, never Google's body, a key or a token.
    ``words`` overrides the code's default text where the call class words it
    differently (a Drive refusal names the tenant account's access).

    ``status``, ``retry_after`` and ``reason`` are set only by the Drive read surface,
    so the connector error table (``drive_errors``) can classify a read for retry; the
    IAM calls leave them None and are handled by their own callers. ``reason`` is the
    body's ``error.errors[].reason`` (a 403's quota, disabled-API or sharing class).
    """

    def __init__(
        self,
        code: str,
        words: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
        reason: str | None = None,
    ):
        self.code = code
        self.status = status
        self.retry_after = retry_after
        self.reason = reason
        super().__init__(words if words is not None else problem_text(code))


@dataclass(frozen=True)
class DriveItem:
    """One file or shared drive the tenant's account can see: its ID, name and link.

    ``kind`` is ``folder``, ``file``, ``shared_drive``, ``sheet``, ``template`` or
    ``section``, so the grant picker knows which grant to add. ``tab`` is empty on a
    listing; the picker's tab step fills it for a Sheet before the grant is added.
    ``mime_type`` is the file's Drive mime type (the template picker offers Docs and decks);
    ``folder_id`` is empty on a listing, the template picker's folder step fills it before
    the grant is added. ``drive_id`` is the shared drive the item sits in, empty for one in
    My Drive; the template picker offers only folders with one as destinations (D-49).
    ``heading`` is empty on a listing; a section pick fills it with the heading the creator
    names (D-50).
    """

    id: str
    name: str
    link: str
    kind: str = "file"
    tab: str = ""
    mime_type: str = ""
    folder_id: str = ""
    drive_id: str = ""
    heading: str = ""


@dataclass(frozen=True)
class DriveListing:
    """The first ``LIST_CAP`` items the account can see, and whether more are shared."""

    items: list[DriveItem]
    more: bool


@dataclass(frozen=True)
class DrivePerson:
    """Somebody Drive names on a file."""

    email: str | None  # None when Google does not show it
    is_us: bool = False  # the account this system reads with


@dataclass(frozen=True)
class DriveFile:
    """One Drive file or folder's metadata: references and small values, never content.

    ``version`` is Drive's monotonically increasing revision number, as a string; the
    indexer re-exports a file only when it changes. ``mime_type`` decides whether the
    node is a folder (walked), an exportable Doc/Sheet/Slides, or a skipped type.
    ``parents`` are the folder IDs the file sits in (``files.get`` only); the search
    re-check walks them up to the granted root. ``drive_id`` is the shared drive the file
    sits in (``files.get`` only), empty for a file in My Drive; the template write's checks
    refuse a destination folder whose ``drive_id`` is empty or not the recorded one (D-49).
    ``owners`` (none for a file in a shared drive) and ``last_editor`` are who looks after it,
    ``files.get`` only.
    """

    id: str
    name: str
    mime_type: str
    version: str = ""
    web_view_link: str = ""
    trashed: bool = False
    parents: tuple[str, ...] = ()
    drive_id: str = ""
    owners: tuple[DrivePerson, ...] = ()
    last_editor: DrivePerson | None = None


@dataclass(frozen=True)
class FolderFile:
    """One thing that is directly in a folder: when it was made, and the names of the
    ``appProperties`` this app set on it."""

    id: str
    mime_type: str
    created: datetime
    app_properties: frozenset[str] = frozenset()


@dataclass(frozen=True)
class DriveSection:
    """One headed stretch of an exported file's text.

    A Doc or Slides export is one section with no heading; a Sheet gives one section per
    tab, its name the heading and its rows the text (CSV). The indexer turns these into
    the same heading/text blocks a Notion page gives, so chunking is shared.
    """

    heading: str
    text: str


@dataclass(frozen=True)
class DriveComment:
    """One comment on a file: its ID, its text, and whether the tenant's own account
    wrote it (Drive's ``author.me``). The marker lookup counts only the account's own
    comments, as Notion's counts only the integration's."""

    id: str
    content: str
    mine: bool


@dataclass(frozen=True)
class SheetDate:
    """A date cell: the serial number (days since 1899-12-30) and the cell's DATE format
    pattern, empty for the locale's default."""

    serial: int
    pattern: str = ""


@dataclass(frozen=True)
class SheetTab:
    """One tab of a Sheet as the append write needs it: references and small values.

    ``sheet_id`` is the tab's numeric ID (the Sheets API addresses tabs by it, not by
    name); ``header`` is its first row's column names; ``data_rows`` is the number of rows
    that hold data, so the appended row lands at that zero-based index. From a whole-tab read,
    ``dates`` maps each date column's name to its format pattern (a column whose last data
    cell is a number formatted as a DATE), and ``row_formats`` holds, by column index, the
    number formats already on the row the append lands on. The read these come
    from asks for the granted tab alone (``ranges``): the whole tab for a draft and for the
    write, the header alone for submit's and reconcile's check. The response's cell values
    are never kept beyond the header.
    """

    sheet_id: int
    header: tuple[str, ...]
    data_rows: int
    header_row: int = 1
    first_column: str = "A"
    dates: dict[str, str] = field(default_factory=dict)
    row_formats: dict[int, dict] = field(default_factory=dict)


# The one written form of a date that a Sheet write turns into a real one (D-48).
ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")

# A Sheet's header is the first row, within this many rows from the top, with at least two
# non-empty cells (D-48).
HEADER_SCAN_ROWS = 20
HEADER_MIN_CELLS = 2


@dataclass(frozen=True)
class HeaderAt:
    """Where a grant recorded its header: the 1-based row, the A1 letter of its first
    column and how many columns it spans (0 reads the row to its last non-empty cell, as a
    legacy grant without a recorded place does)."""

    row: int = 1
    first_column: str = "A"
    width: int = 0


def column_letter(index: int) -> str:
    """The A1 letter of a zero-based column index (0 is A, 26 is AA)."""
    letters = ""
    index += 1
    while index:
        index, rest = divmod(index - 1, 26)
        letters = chr(ord("A") + rest) + letters
    return letters


def column_index(letter: str) -> int:
    """The zero-based index of an A1 column letter (A is 0, AA is 26)."""
    index = 0
    for char in letter.upper():
        index = index * 26 + (ord(char) - ord("A") + 1)
    return index - 1


@dataclass(frozen=True)
class SheetMetadata:
    """One developer metadata entry on a Sheet: its ID, key, value and the zero-based row
    it marks. The append write's marker lookup searches by key and value (D-48)."""

    metadata_id: int
    key: str
    value: str
    row_index: int


@dataclass(frozen=True)
class DocParagraph:
    """One paragraph of a Doc as the section write needs it: its text (ending in a
    newline), its named style (``HEADING_1``..``HEADING_6``, ``TITLE``, ``SUBTITLE`` or
    ``NORMAL_TEXT``) and its ``startIndex``/``endIndex`` in the document body, as Google
    reports them (UTF-16 code-unit offsets). The section write locates a marker line and the
    paragraphs under it by these (D-50).

    ``bold`` and ``underline`` say every non-blank text run of the paragraph carries that
    style, and ``rule`` that the paragraph is a horizontal line (Google gives it a
    ``horizontalRule`` element). A normal line that is wholly bold, underlined or in capitals
    can mark a section as a heading style does."""

    text: str
    style: str
    start_index: int
    end_index: int
    bold: bool = False
    underline: bool = False
    rule: bool = False

    @property
    def caps(self) -> bool:
        """Whether the line's letters are all capitals (it has at least one letter)."""
        return self.text.strip().isupper()


@dataclass(frozen=True)
class DocCell:
    """One cell of a table: its text (a single paragraph, without its final newline) and the
    UTF-16 range ``[start_index, end_index)`` of that text, which a cell write deletes and
    refills. ``plain`` is False for a cell holding several paragraphs or anything but text,
    which the section write does not edit; ``why`` names what it holds ("an image", "several
    paragraphs") (D-50)."""

    text: str
    start_index: int
    end_index: int
    plain: bool = True
    why: str = ""


@dataclass(frozen=True)
class DocTable:
    """One table of the body: its UTF-16 range and its rows of cells (D-50)."""

    start_index: int
    end_index: int
    rows: tuple[tuple[DocCell, ...], ...]


# Stands for one index unit of a paragraph element that is not text (an image, a chip, an
# equation, a footnote mark, a line), so a segment's text keeps Google's indexes.
OBJECT_MARK = "\ufffc"
# What Google puts in a text run, one index unit each, where something is not text.
GOOGLE_OBJECT_CHAR = "\ue907"


class DocForeign(NamedTuple):
    """Something of the body that is not text, a horizontal line or a table: the UTF-16 range
    it fills and what a person calls it ("a page break")."""

    start_index: int
    end_index: int
    what: str


class DocSegment(NamedTuple):
    """One unbroken stretch of the body's text (D-62): the paragraphs between two tables or
    section breaks, or the content of one table cell. A character's index in the Doc is
    ``start_index`` plus the UTF-16 length of the text before it; ``OBJECT_MARK`` holds the
    place of what is not text."""

    start_index: int
    text: str
    cell: bool = False


class DocSuggestedText(NamedTuple):
    """One run of text a pending suggestion inserts or deletes, as the inline suggestions view
    shows it (D-54): the IDs of the suggestions on the run (a run can carry several and counts
    once), its text and the UTF-16 index it sits at in the Doc as it was before any suggestion.
    An insertion's index is where its text goes in; a deletion's is where its text starts. The
    view carries no author, so a reconcile matches on the text inside the granted section."""

    ids: tuple[str, ...]
    text: str
    start_index: int


@dataclass(frozen=True)
class DocRead:
    """One ``documents.get`` of a Doc: its ``revisionId`` (the section write's lock), its
    title and its body's paragraphs and tables. References and small values plus the section
    text the draft freezes; the revisionId is what the write's ``writeControl`` names (D-50).

    ``paragraphs`` are the body's top-level paragraphs (a table's cell paragraphs are in
    ``tables``). ``foreign`` is everything else in the body, in a paragraph (images, chips, page
    breaks, equations, footnote marks) or between two (section breaks), the Doc's own and what a
    suggestion adds: the section's text cannot show it and a replace would delete it, so a
    section whose content range overlaps one is refused (D-50).

    The Doc is always read as it was before any pending suggestion — inserted text left out,
    deleted text kept, every index as it was — so a section's layout is the same with or
    without a suggestion pending (D-54). The text pending suggestions insert is in
    ``insertions`` and the text they delete in ``deletions``, both at the index it had before
    any suggestion. Only a suggestion of text is listed: a style-only suggestion is not seen.

    ``segments`` is the same text as unbroken stretches, every table cell included, for an
    edit anywhere in the body. ``tabs`` is how many tabs the Doc has, counted only by a read
    that asked for it; the rest is always the first tab's (D-62)."""

    revision_id: str
    title: str
    paragraphs: tuple[DocParagraph, ...]
    foreign: tuple[DocForeign, ...] = ()
    tables: tuple[DocTable, ...] = ()
    insertions: tuple[DocSuggestedText, ...] = ()
    deletions: tuple[DocSuggestedText, ...] = ()
    segments: tuple[DocSegment, ...] = ()
    tabs: int = 1


class DocEdit(NamedTuple):
    """One edit of a Doc write, in the Doc's indices as read. The text is inserted first,
    then the old range ``[delete_start, delete_end)`` deleted (its indices are those after the
    insertion: shifted when the text went in before it), then the inserted range
    ``[style_start, style_end)`` has its bold and underline switched off, and with
    ``paragraphs`` its paragraphs set to NORMAL_TEXT with their bullets cleared. A write
    carries its edits last-in-the-Doc first, so each one's indices still hold when it runs
    (D-50)."""

    insert_index: int
    insert_text: str
    delete_start: int
    delete_end: int
    style_start: int = 0
    style_end: int = 0
    paragraphs: bool = False

    @property
    def old_range(self) -> tuple[int, int]:
        """The deleted range in the Doc's indices as read, before the text was inserted."""
        shift = utf16_len(self.insert_text) if self.insert_index <= self.delete_start else 0
        return self.delete_start - shift, self.delete_end - shift

    @property
    def span(self) -> tuple[int, int]:
        """Where the edit starts and ends in the Doc's indices as read, whatever it does: an
        insertion alone is one place, a deletion alone its range."""
        if self.delete_end <= self.delete_start:
            return self.insert_index, self.insert_index
        start, end = self.old_range
        if not self.insert_text:
            return start, end
        return min(start, self.insert_index), max(end, self.insert_index)

    def moved(self, by: int) -> DocEdit:
        """The same edit ``by`` index units further on."""
        styled = by if self.style_end > self.style_start else 0
        return self._replace(
            insert_index=self.insert_index + by,
            delete_start=self.delete_start + by,
            delete_end=self.delete_end + by,
            style_start=self.style_start + styled,
            style_end=self.style_end + styled,
        )


def in_write_order(edits: list[DocEdit]) -> list[DocEdit]:
    """The edits in the order a write runs them: last in the Doc first, so none moves the text
    a later one names. Of two that start at one place, the one that reaches further runs first."""
    return sorted(edits, key=lambda edit: edit.span, reverse=True)


def utf16_len(text: str) -> int:
    """A string's length in UTF-16 code units, the offset unit Google Docs indexes by."""
    return len(text.encode("utf-16-le")) // 2


class GoogleAccounts(Protocol):
    """The deployment's hold on the tenant accounts: create-or-find, delete, and list."""

    def account_email(self, account_id: str) -> str:
        """The address Google gives the account: its ID at the project's domain."""
        ...

    async def ensure_account(self, account_id: str) -> str:
        """Create the account, or find the one a retried connect already made (409).
        Returns its email."""
        ...

    async def delete_account(self, email: str) -> bool:
        """Delete the account by its email — the row's stored email, so a project move
        still deletes the old account. False when it is already gone at Google (404)."""
        ...

    async def check_sign_in(self, connector: str, email: str, refresh_token: str) -> None:
        """Trade a new sign-in's refresh token once. ``reconnect_needed`` when Google has ended
        it since."""
        ...

    async def revoke_user(self, email: str, refresh_token: str) -> None:
        """Revoke the agent user's refresh token at Google, which ends every sign-in of that
        user here, and forget its access tokens. Only ``google_connections.revoke_unless_held``
        calls it. Best effort: a refusal or a lost connection is logged by code and never
        raised, because the caller's change must stand."""
        ...

    # Google Calendar. These raise ``CalendarError``, a sign-in problem included.

    async def read_calendar(self, email: str, calendar_id: str) -> CalendarInfo:
        """One calendar's name, time zone and the account's access to it."""
        ...

    async def list_events(
        self, email: str, calendar_id: str, start: datetime, end: datetime, limit: int
    ) -> EventPage:
        """The first ``limit`` events that touch the time from ``start`` to ``end``, by start,
        each date of a repeated event on its own."""
        ...

    async def busy_times(
        self, email: str, calendar_ids: list[str], start: datetime, end: datetime
    ) -> list[Busy]:
        """When any of the calendars (at most 50) is busy. One that Google could not read
        raises: it is never left out as if it were free."""
        ...

    async def get_event(
        self, email: str, calendar_id: str, event_id: str
    ) -> CalendarEvent | DeletedEvent | None:
        """One event by its ID, or None when Google does not know it."""
        ...

    async def insert_event(self, email: str, calendar_id: str, event: NewEvent) -> CalendarEvent:
        """Create an event under the ID it names, in one request. Its guests, if any, are
        emailed. An ID already used raises with status 409."""
        ...

    async def move_event(
        self,
        email: str,
        calendar_id: str,
        event_id: str,
        etag: str,
        start: datetime,
        end: datetime,
        zone: str,
        key: str,
        *,
        notify: bool,
    ) -> CalendarEvent | DeletedEvent:
        """Give an event other times and leave ``key`` on it, in one request that Google makes
        only while the event is at ``etag``: otherwise it raises with status 412. ``notify``
        emails the guests."""
        ...

    async def check_calendar_access(self, email: str) -> None:
        """Ask Calendar one question about the account's own address, to see that the sign-in
        and the API work. It needs no shared calendar."""
        ...

    async def list_shared(self, email: str) -> DriveListing:
        """The first 100 files shared with the account and shared drives it is a member
        of, and whether more are shared."""
        ...

    async def list_folder(self, email: str, folder_id: str) -> DriveListing:
        """One level of a folder or a shared drive's root for the grant picker: its
        non-trashed children, folders first then by name, at most 100, and whether more
        are there. A folder the account cannot see raises ``GoogleError``."""
        ...

    async def list_folder_files(self, email: str, folder_id: str) -> list[FolderFile]:
        """Every non-trashed child of a folder, with what a look for new files needs. A folder
        the account cannot see lists as empty."""
        ...

    async def list_children(self, email: str, folder_id: str) -> list[DriveFile]:
        """Every non-trashed child of a folder (files and sub-folders), paging through
        Drive's list. Metadata only, never content."""
        ...

    async def get_file(self, email: str, file_id: str) -> DriveFile:
        """One file or folder's metadata, its parents included. A 404 or 403 raises
        ``GoogleError`` with its status and reason, so the caller can classify the
        refusal (gone, retryable quota, or a lasting failure)."""
        ...

    async def export_file(self, email: str, file_id: str, mime_type: str) -> list[DriveSection]:
        """A Doc, Sheet or Slides as text sections. Docs and Slides export to plain text;
        a Sheet gives one CSV section per tab, its name the heading."""
        ...

    async def get_drive(self, email: str, drive_id: str) -> DriveFile:
        """A shared drive's root as a folder node (``drives.get``): its ID and name."""
        ...

    async def list_drive_children(self, email: str, drive_id: str) -> list[DriveFile]:
        """The shared drive root's non-trashed children, listed drive-scoped
        (``corpora=drive`` with the drive's ID). Metadata only, never content."""
        ...

    async def list_comments(self, email: str, file_id: str) -> list[DriveComment]:
        """Every comment on a file, paging through Drive's list, each with whether the
        tenant's own account wrote it. The marker lookup of a comment write (D-47)."""
        ...

    async def create_comment(self, email: str, file_id: str, content: str) -> str:
        """Post a comment on a file as the tenant's account; returns the comment's ID."""
        ...

    async def read_sheet(
        self,
        email: str,
        file_id: str,
        tab: str,
        header_only: bool = False,
        header_at: HeaderAt | None = None,
    ) -> SheetTab:
        """One tab's numeric sheet ID, header row and count of data rows, read from the
        spreadsheet's grid data (one ``spreadsheets.get`` asking ``ranges`` for the granted
        tab alone). ``header_only`` asks for the header alone: for the recorded place
        ``header_at`` (just that row's span) or, with none, the tab's first 20 rows, where
        the header is the first row with two or more non-empty cells; ``data_rows`` then
        counts only what was read. Without ``header_only`` the whole tab is read and the
        header is taken from ``header_at`` (row 1, column A when none). A tab the Sheet
        does not have raises ``GoogleError`` (a 400), so the caller refuses rather than
        appends blind."""
        ...

    async def list_sheet_tabs(self, email: str, file_id: str) -> list[str]:
        """The Sheet's tab titles (one ``spreadsheets.get`` of ``sheets.properties.title``
        only), for the picker's tab step. Never the tabs' content."""
        ...

    async def search_sheet_metadata(
        self, email: str, file_id: str, key: str, value: str
    ) -> list[SheetMetadata]:
        """The developer metadata entries matching ``key`` and ``value``
        (``developerMetadata:search``): the marker lookup of an append write (D-48)."""
        ...

    async def append_sheet_row(
        self,
        email: str,
        file_id: str,
        sheet_id: int,
        row: list[str | int | float | SheetDate],
        row_index: int,
        key: str,
        value: str,
        first_column: str = "A",
        keep_formats: dict[int, dict] | None = None,
    ) -> str:
        """Append ``row`` and mark it with developer metadata in ONE atomic batchUpdate
        (``appendCells`` then ``createDeveloperMetadata`` on the appended row), so a lost
        response never leaves an unmarked row. A text cell is sent as ``stringValue`` and
        lands literally (never parsed into a formula or another type); a number as
        ``numberValue``; a ``SheetDate`` as its serial number with its DATE format. Only a
        row with a date writes number formats, and then ``keep_formats`` (the formats the
        landing row already had, by column index) is sent back so no other cell loses its
        own. The row is padded with empty cells up to ``first_column`` (the
        column the grant's header starts in), so its values land under the header's columns;
        the row lands after the last row with data anywhere in the tab. Returns the created
        metadata's ID."""
        ...

    async def copy_file(
        self, email: str, template_id: str, folder_id: str, title: str, key: str, value: str
    ) -> DriveFile:
        """Copy a template Doc into a folder as a new Doc titled ``title``, carrying the
        marker appProperty (``key``: ``value``) in the SAME ``files.copy`` request, so a lost
        response never leaves an unmarked copy a retry would make again. Returns the new
        Doc's metadata (D-49)."""
        ...

    async def search_app_properties(
        self, email: str, folder_id: str, drive_id: str, key: str, value: str
    ) -> list[DriveFile]:
        """The non-trashed files in ``folder_id`` carrying the appProperty ``key``: ``value``
        (``files.list`` with ``appProperties has``, drive-scoped): the marker lookup of a
        create-from-template write (D-49)."""
        ...

    async def fill_doc(
        self,
        email: str,
        file_id: str,
        replacements: list[tuple[str, str]],
        file_type: str = "",
    ) -> None:
        """Apply the ordered ``(old, new)`` literal replacements in ONE
        ``batchUpdate`` of a Doc, or of a deck (``file_type``): one ``replaceAllText`` per
        pair, ``matchCase``. They are the
        create write's two passes — every raw ``{{blank}}`` form to its sentinel, then each
        sentinel to its value — so a value containing another blank's placeholder lands
        literally (D-49). A string no longer present is a no-op, so a retry fills only what
        is left."""
        ...

    async def read_template_text(self, email: str, file_id: str, file_type: str = "") -> str:
        """The text of every part of a Doc, or of a deck (``file_type``; see
        ``deck_template_text``), that can hold a ``{{blank}}``. For a Doc: one
        ``documents.get`` of every tab's body, headers, footers and footnotes, joined with
        newlines. The plain-text export leaves headers and footers out, so the template
        blank read and the post-fill check use this instead (D-49)."""
        ...

    async def read_doc(
        self, email: str, file_id: str, *, suggestions: bool = False, count_tabs: bool = False
    ) -> DocRead:
        """One ``documents.get`` of a Doc: its revisionId, title and body paragraphs (each
        with its text, named style and UTF-16 start/end index). The section write reads the
        heading and the text under it from this, and locks the write to its revisionId
        (D-50). Every read asks for ``SUGGESTIONS_INLINE``; the text pending suggestions insert
        or delete is listed apart (``DocRead.insertions`` and ``deletions``, D-54);
        ``suggestions`` words the view-only refusal. With ``count_tabs`` the same request also says how many tabs
        the Doc has (``DocRead.tabs``, D-62). A Doc that is gone or
        unreadable raises ``GoogleError`` with its status."""
        ...

    async def replace_doc_section(
        self, email: str, file_id: str, required_revision_id: str, edits: list[DocEdit]
    ) -> str:
        """Write a section's edits in ONE Docs ``documents.batchUpdate`` carrying
        ``writeControl.requiredRevisionId``. Each edit (``DocEdit``) inserts its text first
        (so the new paragraphs take the style at the index), then deletes the shifted old range;
        a non-zero style range is normalised to plain text with its bullets cleared (an empty
        part, which has no paragraph to inherit from). The edits come last-in-the-Doc first, so
        every index still holds. The revision is the lock — a Doc that moved since the read
        answers 400 (``revision_mismatch``) and nothing is written. Returns the Doc's ID
        (D-50)."""
        ...

    async def suggest_doc_section(
        self, email: str, file_id: str, required_revision_id: str, edits: list[DocEdit]
    ) -> tuple[str, ...]:
        """``replace_doc_section`` as a suggestion (D-54): the same requests in ONE batchUpdate
        carrying ``writeControl`` with ``requiredRevisionId`` and ``writeMode: SUGGEST``, so
        the Doc's text is unchanged until its owner accepts. Returns the created or updated
        suggestion IDs. A response that saved no suggestion, or whose comment state is not
        ``ALL_SAVED``, raises ``GoogleError`` (``refused``): nothing is done."""
        ...

    async def read_deck(self, email: str, file_id: str) -> DeckRead:
        """The text on a deck's slides and the revision it was read at. ``view_only`` for an
        account that may not change the deck."""
        ...

    async def replace_slide_text(
        self, email: str, file_id: str, revision_id: str, slide_id: str, old: str, new: str
    ) -> int:
        """Replace ``old`` everywhere on one slide, if the deck is still at ``revision_id``, and
        return how many places Google changed. A deck that moved is a 400, as is any other
        request Google does not take: nothing was written."""
        ...

    async def read_form(self, email: str, form_id: str) -> GoogleForm:
        """A form's title and questions, without any answer."""
        ...

    async def list_form_answers(
        self, email: str, form_id: str, since: datetime | None, most: int
    ) -> tuple[list[FormAnswer], bool]:
        """Up to ``most`` answers sent at or after ``since``, in no promised order, and whether
        those are all."""
        ...

    async def list_answer_times(
        self, email: str, form_id: str, since: datetime
    ) -> dict[str, datetime]:
        """Every answer sent, or sent again, at or after ``since``: its ID and when. Google is
        asked for nothing that a person wrote."""
        ...

    async def read_form_answer(self, email: str, form_id: str, answer_id: str) -> FormAnswer:
        """One answer as it is now."""
        ...


def _code_for(status: int) -> str:
    if status == 400:
        return "refused"
    if status in (401, 403):
        return "permission_denied"
    if status == 404:
        return "not_found"
    if status == 429:
        return "rate_limited"
    return "unavailable"


# Longest wait taken from a Retry-After header, so one odd header cannot park an activity.
MAX_RETRY_AFTER_SECONDS = 300


def _retry_after_seconds(response: requests.Response) -> float | None:
    """Seconds from a ``Retry-After`` header in whole seconds, or None."""
    try:
        seconds = int(response.headers.get("retry-after"))
    except (TypeError, ValueError):
        return None
    return float(min(max(seconds, 0), MAX_RETRY_AFTER_SECONDS))


def _json_object(response: requests.Response) -> dict:
    """A 2xx body as a JSON object. A body that is not JSON, or not an object, is
    Google unavailable — never a decode error escaping to the caller."""
    try:
        body = response.json()
    except ValueError as err:
        raise GoogleError("unavailable") from err
    if not isinstance(body, dict):
        raise GoogleError("unavailable")
    return body


def _drive_reason(response: requests.Response) -> str | None:
    """The first ``error.errors[].reason`` of an error body, or the ``error.details[].reason``
    the newer APIs give for one that is switched off. None when the body carries neither (a
    refusal with no reason reads as lost sharing)."""
    try:
        error = response.json()["error"]
        found = [e.get("reason") for e in [*error.get("errors", []), *error.get("details", [])]]
    except (ValueError, KeyError, TypeError, AttributeError):
        return None
    reasons = [reason for reason in found if isinstance(reason, str)]
    return next((r for r in reasons if r in DRIVE_DISABLED_REASONS), next(iter(reasons), None))


# What is read of one event: enough to show it, and to tell whether and how it may be changed.
EVENT_FIELDS = (
    "id,status,summary,start,end,htmlLink,visibility,etag,recurrence,attendees(email),"
    "attendeesOmitted,organizer(self),guestsCanModify,extendedProperties(private)"
)


def _event_path(calendar_id: str, event_id: str) -> str:
    return f"{quote(calendar_id, safe='')}/events/{quote(event_id, safe='')}"


def _free_busy_error(errors: Any) -> CalendarError:
    """Why Google could not say when one calendar is busy, from an answer that is itself 200."""
    try:
        reason = errors[0]["reason"]
    except (KeyError, TypeError, IndexError):
        reason = None
    if reason == "notFound":
        return CalendarError("not_found", status=404, reason=reason)
    if reason in DRIVE_QUOTA_REASONS:
        return CalendarError("rate_limited", status=429, reason=reason)
    if reason in ("forbidden", "insufficientPermissions"):
        return CalendarError("permission_denied", status=403, reason=reason)
    return CalendarError("unavailable", status=503)


class TokenKey(NamedTuple):
    """What an access token was minted for. ``sign_in`` is a hash of the agent user's refresh
    token, empty for a service account."""

    email: str
    scopes: tuple[str, ...]
    sign_in: str = ""

    @classmethod
    def of(cls, connector: str, email: str, refresh_token: str | None) -> TokenKey:
        sign_in = (
            "" if refresh_token is None else hashlib.sha256(refresh_token.encode()).hexdigest()
        )
        return cls(email, SCOPES[connector], sign_in)


class RealGoogleAccounts:
    def __init__(
        self,
        project_id: str,
        service_account_key: str,
        session: AuthorizedSession | None = None,
        drive_session: requests.Session | None = None,
        clock: Callable[[], datetime] = utcnow,
        oauth_client_id: str | None = None,
        oauth_client_secret: str | None = None,
    ):
        try:
            info = json.loads(service_account_key)
            credentials = service_account.Credentials.from_service_account_info(
                info, scopes=[CLOUD_PLATFORM]
            )
        except (ValueError, KeyError, TypeError) as err:
            raise GoogleError("invalid_key") from err
        self._project = project_id
        self._session = AuthorizedSession(credentials) if session is None else session
        # Drive calls carry the TENANT account's minted token, so they run on a plain
        # session: an AuthorizedSession would stamp the deployment token over it and
        # read as the deployment account, not the tenant's. Production makes one per
        # call; a test injects its mocked session here.
        self._drive_session = drive_session
        self._clock = clock
        # By address, scopes and sign-in (a hash of the refresh token, "" for a service
        # account), so no call is served another connector's token or an earlier sign-in's.
        self._tokens: dict[TokenKey, tuple[str, datetime]] = {}
        # The agent user's refresh token for a connector and an address (D-53). Set once the
        # stores exist; unset, every email is a service account.
        self._oauth_client = (oauth_client_id, oauth_client_secret)
        self._user_refresh_token: Callable[[str, str], Awaitable[str | None]] | None = None
        # The deployment session and the token cache are shared: the IAM calls (create,
        # delete, mint) serialize on this lock. Drive pages never take it.
        self._iam_lock = asyncio.Lock()

    def account_email(self, account_id: str) -> str:
        return f"{account_id}@{self._project}.iam.gserviceaccount.com"

    def use_user_tokens(
        self, refresh_token_for: Callable[[str, str], Awaitable[str | None]]
    ) -> None:
        """Give the client the lookup of an agent user's refresh token by connector and
        address: the token the tenant stored for that connection when an admin signed in as
        that user, None when there is no such connection."""
        self._user_refresh_token = refresh_token_for

    def _send(
        self,
        session: requests.Session,
        method: str,
        url: str,
        timeout: int = REQUEST_TIMEOUT,
        **kwargs,
    ) -> requests.Response:
        try:
            return session.request(method, url, timeout=timeout, **kwargs)
        except RefreshError as err:
            if getattr(err, "retryable", False):
                # google-auth marks a server fault (5xx, temporarily_unavailable) retryable:
                # Google's side, not a rejected key.
                raise GoogleError("unavailable") from err
            raise GoogleError("invalid_key") from err
        except (TransportError, requests.RequestException) as err:
            raise GoogleError("unavailable") from err

    def _request(self, method: str, url: str, **kwargs) -> requests.Response:
        return self._send(self._session, method, url, **kwargs)

    def _check(self, response: requests.Response) -> None:
        if response.status_code >= 400:
            raise GoogleError(_code_for(response.status_code))

    def _check_drive(self, response: requests.Response) -> None:
        status = response.status_code
        if status < 400:
            return
        retry_after = _retry_after_seconds(response)
        if status in (401, 403):
            reason = _drive_reason(response) if status == 403 else None
            if reason in DRIVE_QUOTA_REASONS:
                # A quota wave, not lost sharing: retry like a 429, with Google's wait.
                raise GoogleError(
                    "rate_limited", status=status, retry_after=retry_after, reason=reason
                )
            if reason in DRIVE_DISABLED_REASONS and (api := _switched_apart(response.url)):
                raise GoogleError(
                    API_OFF,
                    f"This deployment's Google setup is not working: the {api} API is off. "
                    "Ask whoever runs this deployment to switch it on.",
                    status=status,
                    reason=reason,
                )
            raise GoogleError(
                "permission_denied",
                DRIVE_REFUSED_TEXT,
                status=status,
                retry_after=retry_after,
                reason=reason,
            )
        raise GoogleError(_code_for(status), status=status, retry_after=retry_after)

    async def ensure_account(self, account_id: str) -> str:
        email = self.account_email(account_id)

        def call() -> str:
            response = self._request(
                "POST",
                f"{IAM}/projects/{self._project}/serviceAccounts",
                json={"accountId": account_id, "serviceAccount": {"displayName": DISPLAY_NAME}},
                timeout=IAM_TIMEOUT,
            )
            created = response.status_code < 300
            if response.status_code == 409:
                response = self._request(
                    "GET",
                    f"{IAM}/projects/{self._project}/serviceAccounts/{email}",
                    timeout=IAM_TIMEOUT,
                )
                if response.status_code == 404:
                    # The IAM API is eventually consistent: a delete still propagating
                    # reads as "exists" to create and "gone" to get. Re-creating the ID
                    # is the documented path once the delete lands; undelete would
                    # restore the old identity, which an intentional disconnect rejects.
                    raise GoogleError("recently_deleted")
                created = False
            self._check(response)
            try:
                found = _json_object(response)["email"]
            except KeyError as err:
                raise GoogleError("unavailable") from err
            if created:
                # A re-created account is a new identity: the old token is stale.
                self._forget_tokens(email)
            return found

        async with self._iam_lock:
            return await asyncio.to_thread(call)

    async def delete_account(self, email: str) -> bool:
        def call() -> bool:
            response = self._request(
                "DELETE",
                f"{IAM}/projects/{self._project}/serviceAccounts/{email}",
                timeout=IAM_TIMEOUT,
            )
            if response.status_code == 404:
                return False
            self._check(response)
            return True

        async with self._iam_lock:
            gone = await asyncio.to_thread(call)
            # Deleted or already gone: a cached token for the account is stale either way.
            self._forget_tokens(email)
            return gone

    def _forget_tokens(self, email: str) -> None:
        for key in list(self._tokens):
            if key.email == email:
                self._tokens.pop(key, None)

    def _token_for(self, connector: str, email: str, refresh_token: str | None = None) -> str:
        """An access token of the account with the connector's scopes: minted for the service
        account, or traded from the agent user's refresh token."""
        key = TokenKey.of(connector, email, refresh_token)
        cached = self._tokens.get(key)
        if cached is not None and cached[1] - TOKEN_MARGIN > self._clock():
            return cached[0]
        if refresh_token is not None:
            return self._mint_user_token(key, refresh_token)
        response = self._request(
            "POST",
            f"{IAM_CREDENTIALS}/projects/-/serviceAccounts/{email}:generateAccessToken",
            json={"scope": list(key.scopes), "lifetime": TOKEN_LIFETIME},
        )
        if response.status_code == 404:
            # The account is gone at Google: a lost sign-in, final like a rejected one.
            raise GoogleError("not_found", status=401)
        self._check(response)
        try:
            body = _json_object(response)
            token = body["accessToken"]
            expires = datetime.fromisoformat(body["expireTime"])
        except (KeyError, ValueError, TypeError) as err:
            raise GoogleError("unavailable") from err
        self._tokens[key] = (token, expires)
        return token

    def _mint_user_token(
        self, key: TokenKey, refresh_token: str, timeout: int = REQUEST_TIMEOUT
    ) -> str:
        client_id, client_secret = self._oauth_client
        if not client_id or not client_secret:
            # This process has no OAuth client: a deployment fault, not a lost sign-in.
            raise GoogleError("not_configured", status=401)
        session = self._drive_session_for_call()
        try:
            response = self._send(
                session,
                "POST",
                OAUTH_TOKEN_URL,
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": refresh_token,
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "scope": " ".join(key.scopes),
                },
                timeout=timeout,
            )
        finally:
            if self._drive_session is None:
                session.close()
        if response.status_code >= 400:
            try:
                reason = _json_object(response).get("error")
            except GoogleError:
                reason = None
            if reason == "invalid_grant":
                # Revoked, expired or the user removed: only a new sign-in helps, so the
                # error is final (a 401 is never retried).
                raise GoogleError("reconnect_needed", status=401)
            if reason in ("invalid_client", "unauthorized_client"):
                # The deployment's OAuth client is wrong or disabled: not this tenant's
                # sign-in, so a reconnect cannot help.
                raise GoogleError("oauth_client_rejected", status=401, reason=reason)
            raise GoogleError(_code_for(response.status_code))
        try:
            body = _json_object(response)
            token = body["access_token"]
            expires = self._clock() + timedelta(seconds=int(body["expires_in"]))
        except (KeyError, ValueError, TypeError) as err:
            raise GoogleError("unavailable") from err
        self._tokens[key] = (token, expires)
        return token

    async def check_sign_in(self, connector: str, email: str, refresh_token: str) -> None:
        key = TokenKey.of(connector, email, refresh_token)
        await asyncio.to_thread(self._mint_user_token, key, refresh_token, IAM_TIMEOUT)

    async def revoke_user(self, email: str, refresh_token: str) -> None:
        def call() -> None:
            session = self._drive_session_for_call()
            try:
                response = self._send(
                    session,
                    "POST",
                    OAUTH_REVOKE_URL,
                    timeout=IAM_TIMEOUT,
                    data={"token": refresh_token},
                )
                if response.status_code >= 400:
                    log.warning("google user token not revoked status=%s", response.status_code)
            except GoogleError as err:
                log.warning("google user token not revoked code=%s", err.code)
            finally:
                if self._drive_session is None:
                    session.close()

        self._forget_tokens(email)
        await asyncio.to_thread(call)

    # --- Google Calendar --------------------------------------------------------------------

    async def _calendar[T](self, email: str, call: Callable[[requests.Session, dict], T]) -> T:
        """One calendar read with the account's token. Whatever goes wrong, the sign-in
        included, is a ``CalendarError``."""

        def run(token: str) -> T:
            session = self._drive_session_for_call()
            try:
                return call(session, {"Authorization": f"Bearer {token}"})
            except (KeyError, ValueError, TypeError, AttributeError) as err:
                # An answer that is not what Google documents.
                raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        try:
            return await self._with_token(CALENDAR_CONNECTOR, email, run)
        except GoogleError as err:
            raise CalendarError(
                err.code, str(err), err.status, err.retry_after, err.reason
            ) from err

    def _events(
        self, session: requests.Session, headers: dict, calendar_id: str, params: dict
    ) -> dict:
        response = self._send(
            session,
            "GET",
            f"{CALENDAR}/calendars/{quote(calendar_id, safe='')}/events",
            headers=headers,
            params=params,
        )
        self._check_drive(response)
        return _json_object(response)

    async def read_calendar(self, email: str, calendar_id: str) -> CalendarInfo:
        def call(session: requests.Session, headers: dict) -> CalendarInfo:
            params = {"maxResults": "1", "fields": "summary,timeZone,accessRole"}
            body = self._events(session, headers, calendar_id, params)
            return CalendarInfo(
                calendar_id,
                body.get("summary") or calendar_id,
                body.get("timeZone") or "",
                body.get("accessRole") or "",
            )

        return await self._calendar(email, call)

    async def list_events(
        self, email: str, calendar_id: str, start: datetime, end: datetime, limit: int
    ) -> EventPage:
        def call(session: requests.Session, headers: dict) -> EventPage:
            events: list[CalendarEvent] = []
            page_token = None
            while True:
                params = {
                    "timeMin": start.isoformat(),
                    "timeMax": end.isoformat(),
                    "singleEvents": "true",
                    "orderBy": "startTime",
                    "maxResults": str(limit),
                    "fields": "nextPageToken,timeZone,accessRole,"
                    "items(id,summary,start,end,htmlLink,visibility,attendees(email),etag)",
                }
                if page_token:
                    params["pageToken"] = page_token
                body = self._events(session, headers, calendar_id, params)
                zone, role = body.get("timeZone") or "", body.get("accessRole") or ""
                events += [parse_event(raw, zone, role) for raw in body.get("items") or ()]
                # A page may hold fewer than asked, even none, with more to come.
                page_token = body.get("nextPageToken")
                if not page_token or len(events) > limit:
                    return EventPage(events[:limit], len(events) > limit, zone)

        return await self._calendar(email, call)

    async def _one_event(
        self,
        email: str,
        method: str,
        path: str,
        body: dict | None = None,
        *,
        params: dict | None = None,
        etag: str | None = None,
    ) -> CalendarEvent | DeletedEvent:
        """One request that Google answers with one event. ``path`` follows ``/calendars/``."""

        def call(session: requests.Session, headers: dict) -> CalendarEvent | DeletedEvent:
            response = self._send(
                session,
                method,
                f"{CALENDAR}/calendars/{path}",
                headers=headers if etag is None else headers | {"If-Match": etag},
                params={"fields": EVENT_FIELDS} | (params or {}),
                json=body,
            )
            self._check_drive(response)
            return parse_found(_json_object(response))

        return await self._calendar(email, call)

    async def get_event(
        self, email: str, calendar_id: str, event_id: str
    ) -> CalendarEvent | DeletedEvent | None:
        try:
            return await self._one_event(email, "GET", _event_path(calendar_id, event_id))
        except CalendarError as err:
            if err.status == 410:
                return DeletedEvent(event_id)
            if err.status == 404:
                return None
            raise

    async def insert_event(self, email: str, calendar_id: str, event: NewEvent) -> CalendarEvent:
        body: dict[str, Any] = {
            "id": event.id,
            "summary": event.title,
            "start": {"dateTime": event.start.isoformat(), "timeZone": event.zone},
            "end": {"dateTime": event.end.isoformat(), "timeZone": event.zone},
            "extendedProperties": {"private": {TASK_PROPERTY: event.key}},
        }
        if event.place:
            body["location"] = event.place
        if event.description:
            body["description"] = event.description
        if event.guests:
            body["attendees"] = [{"email": g} for g in event.guests]
        made = await self._one_event(
            email,
            "POST",
            f"{quote(calendar_id, safe='')}/events",
            body,
            params={"sendUpdates": "all" if event.guests else "none"},
        )
        if isinstance(made, DeletedEvent):
            raise CalendarError("unavailable")
        return made

    async def move_event(
        self,
        email: str,
        calendar_id: str,
        event_id: str,
        etag: str,
        start: datetime,
        end: datetime,
        zone: str,
        key: str,
        *,
        notify: bool,
    ) -> CalendarEvent | DeletedEvent:
        body = {
            "start": {"dateTime": start.isoformat(), "timeZone": zone},
            "end": {"dateTime": end.isoformat(), "timeZone": zone},
            "extendedProperties": {"private": {TASK_PROPERTY: key}},
        }
        params = {"sendUpdates": "all" if notify else "none"}
        path = _event_path(calendar_id, event_id)
        return await self._one_event(email, "PATCH", path, body, params=params, etag=etag)

    async def _free_busy(
        self, email: str, calendar_ids: list[str], start: datetime, end: datetime
    ) -> dict[str, dict]:
        def call(session: requests.Session, headers: dict) -> dict[str, dict]:
            response = self._send(
                session,
                "POST",
                f"{CALENDAR}/freeBusy",
                headers=headers,
                json={
                    "timeMin": start.isoformat(),
                    "timeMax": end.isoformat(),
                    "items": [{"id": i} for i in calendar_ids],
                },
            )
            self._check_drive(response)
            return dict(_json_object(response)["calendars"])

        return await self._calendar(email, call)

    async def busy_times(
        self, email: str, calendar_ids: list[str], start: datetime, end: datetime
    ) -> list[Busy]:
        answers = await self._free_busy(email, calendar_ids, start, end)
        busy: list[Busy] = []
        for calendar_id in calendar_ids:
            answer = answers.get(calendar_id)
            if not isinstance(answer, dict):
                raise CalendarError("unavailable")
            if answer.get("errors"):
                raise _free_busy_error(answer["errors"])
            try:
                busy += [parse_busy(raw) for raw in answer["busy"]]
            except (KeyError, ValueError, TypeError, AttributeError) as err:
                raise CalendarError("unavailable") from err
        return busy

    async def check_calendar_access(self, email: str) -> None:
        now = self._clock()
        await self._free_busy(email, [email], now, now + timedelta(minutes=1))

    async def list_shared(self, email: str) -> DriveListing:
        def call(token: str) -> DriveListing:
            session = self._drive_session if self._drive_session is not None else requests.Session()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                items: list[DriveItem] = []
                more = False
                page_token = None
                while True:
                    params = {
                        "q": "sharedWithMe and trashed=false",
                        "fields": "nextPageToken,files(id,name,mimeType,webViewLink,driveId)",
                        "includeItemsFromAllDrives": "true",
                        "supportsAllDrives": "true",
                        "pageSize": str(LIST_CAP),
                    }
                    if page_token:
                        params["pageToken"] = page_token
                    response = self._send(
                        session, "GET", f"{DRIVE}/files", headers=headers, params=params
                    )
                    self._check_drive(response)
                    body = _json_object(response)
                    try:
                        for file in body.get("files", []):
                            items.append(_picker_item(file))
                    except (KeyError, TypeError) as err:
                        raise GoogleError("unavailable") from err
                    page_token = body.get("nextPageToken")
                    if len(items) >= LIST_CAP:
                        more = bool(page_token) or len(items) > LIST_CAP
                        break
                    if not page_token:
                        break
                # At the cap with files exhausted, one drive still proves "more".
                if len(items) < LIST_CAP or not more:
                    page_token = None
                    while True:
                        params = {
                            "fields": "nextPageToken,drives(id,name)",
                            "pageSize": str(max(1, LIST_CAP - len(items))),
                        }
                        if page_token:
                            params["pageToken"] = page_token
                        response = self._send(
                            session, "GET", f"{DRIVE}/drives", headers=headers, params=params
                        )
                        self._check_drive(response)
                        body = _json_object(response)
                        try:
                            for drive in body.get("drives", []):
                                items.append(
                                    DriveItem(
                                        drive["id"],
                                        drive["name"],
                                        f"https://drive.google.com/drive/folders/{drive['id']}",
                                        "shared_drive",
                                    )
                                )
                        except (KeyError, TypeError) as err:
                            raise GoogleError("unavailable") from err
                        page_token = body.get("nextPageToken")
                        if len(items) >= LIST_CAP:
                            more = more or bool(page_token) or len(items) > LIST_CAP
                            break
                        if not page_token:
                            break
                return DriveListing(items[:LIST_CAP], more)
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    # --- the Drive read surface (knowledge) -------------------------------------------
    # These carry the TENANT account's minted token, like list_shared, and run on a
    # session per call. Errors carry the HTTP status so ``drive_errors`` can classify
    # them for retry; a 404/403 is the tenant account's lost access to the file.

    async def _with_token[T](self, connector: str, email: str, call: Callable[[str], T]) -> T:
        """Run one call of a connector with the account's token. A token Google refuses (401) is
        forgotten and the call runs once more with a new one: a cached token outlives an
        account deleted and made again by another process. Only a 401 is repeated, since a
        refused request wrote nothing; after a timeout or a 5xx a write may have landed.
        Each ``call`` makes at most one write request."""
        token = await self._access_token(connector, email)
        try:
            return await asyncio.to_thread(call, token)
        except GoogleError as err:
            if err.status != 401:
                raise
        # By value: a fresh token another call already minted stays.
        for key, (cached, _) in list(self._tokens.items()):
            if cached == token:
                self._tokens.pop(key, None)
        token = await self._access_token(connector, email)
        return await asyncio.to_thread(call, token)

    async def _access_token(self, connector: str, email: str) -> str:
        if self._user_refresh_token is not None and not email.endswith(SERVICE_ACCOUNT_SUFFIX):
            # An agent user (D-53): the connection (row and credential) gates every token,
            # before the cache, so a disconnect or a switch in any process takes effect on
            # this process's next call, even for a reader built earlier. A row with no
            # credential never falls through to impersonating a service account. The read
            # is a store read, outside the IAM lock.
            refresh = await self._user_refresh_token(connector, email)
            if refresh is None:
                raise GoogleError("reconnect_needed", status=401)
            return await asyncio.to_thread(self._token_for, connector, email, refresh)
        async with self._iam_lock:
            return await asyncio.to_thread(self._token_for, connector, email)

    def _drive_session_for_call(self) -> requests.Session:
        return self._drive_session if self._drive_session is not None else requests.Session()

    async def list_folder(self, email: str, folder_id: str) -> DriveListing:
        def call(token: str) -> DriveListing:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                # The same two reads the indexer makes: ``drives.get`` says the ID is a
                # shared drive's root (listed drive-scoped, as a member can only list it);
                # a 404 means a folder, read with ``files.get`` (which refuses an ID the
                # account cannot see) and listed unscoped.
                drive_id = ""
                response = self._send(
                    session,
                    "GET",
                    f"{DRIVE}/drives/{quote(folder_id, safe='')}",
                    headers=headers,
                    params={"fields": "id,name"},
                )
                if response.status_code == 404:
                    response = self._send(
                        session,
                        "GET",
                        f"{DRIVE}/files/{quote(folder_id, safe='')}",
                        headers=headers,
                        params={"fields": "id", "supportsAllDrives": "true"},
                    )
                else:
                    drive_id = folder_id
                self._check_drive(response)
                items: list[DriveItem] = []
                more = False
                page_token = None
                while True:
                    params = {
                        "q": f"'{folder_id}' in parents and trashed=false",
                        "fields": "nextPageToken,files(id,name,mimeType,webViewLink,driveId)",
                        "includeItemsFromAllDrives": "true",
                        "supportsAllDrives": "true",
                        "orderBy": "folder,name",
                        "pageSize": str(LIST_CAP),
                    }
                    if drive_id:
                        params["corpora"] = "drive"
                        params["driveId"] = drive_id
                    if page_token:
                        params["pageToken"] = page_token
                    response = self._send(
                        session, "GET", f"{DRIVE}/files", headers=headers, params=params
                    )
                    self._check_drive(response)
                    body = _json_object(response)
                    try:
                        for file in body.get("files", []):
                            items.append(_picker_item(file))
                    except (KeyError, TypeError) as err:
                        raise GoogleError("unavailable") from err
                    page_token = body.get("nextPageToken")
                    if len(items) >= LIST_CAP:
                        more = bool(page_token) or len(items) > LIST_CAP
                        break
                    if not page_token:
                        break
                return DriveListing(items[:LIST_CAP], more)
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def list_children(self, email: str, folder_id: str) -> list[DriveFile]:
        def call(token: str) -> list[DriveFile]:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                children: list[DriveFile] = []
                page_token = None
                while True:
                    params = {
                        "q": f"'{folder_id}' in parents and trashed=false",
                        "fields": "nextPageToken,files(id,name,mimeType,version,webViewLink,trashed)",
                        "includeItemsFromAllDrives": "true",
                        "supportsAllDrives": "true",
                        "pageSize": "1000",
                    }
                    if page_token:
                        params["pageToken"] = page_token
                    response = self._send(
                        session, "GET", f"{DRIVE}/files", headers=headers, params=params
                    )
                    self._check_drive(response)
                    body = _json_object(response)
                    try:
                        for file in body.get("files", []):
                            children.append(_drive_file(file))
                    except (KeyError, TypeError) as err:
                        raise GoogleError("unavailable") from err
                    page_token = body.get("nextPageToken")
                    if not page_token:
                        break
                return children
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def list_folder_files(self, email: str, folder_id: str) -> list[FolderFile]:
        def call(token: str) -> list[FolderFile]:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                found: list[FolderFile] = []
                page_token = None
                while True:
                    params = {
                        "q": f"'{folder_id}' in parents and trashed=false",
                        "fields": "nextPageToken,files(id,mimeType,createdTime,appProperties)",
                        "includeItemsFromAllDrives": "true",
                        "supportsAllDrives": "true",
                        "pageSize": "1000",
                    }
                    if page_token:
                        params["pageToken"] = page_token
                    response = self._send(
                        session, "GET", f"{DRIVE}/files", headers=headers, params=params
                    )
                    self._check_drive(response)
                    body = _json_object(response)
                    try:
                        for file in body.get("files", []):
                            found.append(
                                FolderFile(
                                    file["id"],
                                    file["mimeType"],
                                    datetime.fromisoformat(file["createdTime"]),
                                    frozenset(file.get("appProperties") or ()),
                                )
                            )
                    except (KeyError, TypeError, ValueError) as err:
                        raise GoogleError("unavailable") from err
                    page_token = body.get("nextPageToken")
                    if not page_token:
                        break
                return found
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def get_file(self, email: str, file_id: str) -> DriveFile:
        def call(token: str) -> DriveFile:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                params = {
                    "fields": "id,name,mimeType,version,webViewLink,trashed,parents,driveId,"
                    "owners(emailAddress,me),lastModifyingUser(emailAddress,me)",
                    "supportsAllDrives": "true",
                }
                response = self._send(
                    session,
                    "GET",
                    f"{DRIVE}/files/{quote(file_id, safe='')}",
                    headers=headers,
                    params=params,
                )
                self._check_drive(response)
                try:
                    return _drive_file(_json_object(response))
                except (KeyError, TypeError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def export_file(self, email: str, file_id: str, mime_type: str) -> list[DriveSection]:
        def call(token: str) -> list[DriveSection]:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                if mime_type == MIME_SHEET:
                    return self._export_sheet(session, headers, file_id)
                response = self._send(
                    session,
                    "GET",
                    f"{DRIVE}/files/{quote(file_id, safe='')}/export",
                    headers=headers,
                    params={"mimeType": "text/plain"},
                )
                self._check_drive(response)
                return [DriveSection("", response.text)]
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    def _export_sheet(
        self, session: requests.Session, headers: dict, file_id: str
    ) -> list[DriveSection]:
        """Every tab of a Sheet as CSV, its name the heading, through the Sheets API.

        Drive's own ``text/csv`` export only covers the first tab and names none, so the
        tabs are read from the spreadsheet's grid data instead (the Drive read scope
        authorizes the Sheets API)."""
        params = {"fields": "sheets(properties.title,data.rowData.values.formattedValue)"}
        response = self._send(
            session,
            "GET",
            f"{SHEETS}/spreadsheets/{quote(file_id, safe='')}",
            headers=headers,
            params=params,
        )
        self._check_drive(response)
        body = _json_object(response)
        sections: list[DriveSection] = []
        try:
            for sheet in body.get("sheets", []):
                title = sheet["properties"]["title"]
                buffer = io.StringIO()
                writer = csv.writer(buffer, lineterminator="\n")
                grid = (sheet.get("data") or [{}])[0]
                for row in grid.get("rowData", []):
                    writer.writerow(
                        [(cell or {}).get("formattedValue", "") for cell in row.get("values", [])]
                    )
                sections.append(DriveSection(title, buffer.getvalue()))
        except (KeyError, TypeError, IndexError) as err:
            raise GoogleError("unavailable") from err
        return sections

    async def get_drive(self, email: str, drive_id: str) -> DriveFile:
        def call(token: str) -> DriveFile:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                response = self._send(
                    session,
                    "GET",
                    f"{DRIVE}/drives/{quote(drive_id, safe='')}",
                    headers=headers,
                    params={"fields": "id,name"},
                )
                self._check_drive(response)
                body = _json_object(response)
                try:
                    return DriveFile(
                        body["id"],
                        body["name"],
                        MIME_FOLDER,
                        web_view_link=f"https://drive.google.com/drive/folders/{body['id']}",
                    )
                except (KeyError, TypeError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def list_drive_children(self, email: str, drive_id: str) -> list[DriveFile]:
        def call(token: str) -> list[DriveFile]:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                children: list[DriveFile] = []
                page_token = None
                while True:
                    # The drive root's folder ID is the drive's own ID; the drive-scoped
                    # corpora is what lets a member list it at all.
                    params = {
                        "q": f"'{drive_id}' in parents and trashed=false",
                        "corpora": "drive",
                        "driveId": drive_id,
                        "fields": "nextPageToken,files(id,name,mimeType,version,webViewLink,trashed)",
                        "includeItemsFromAllDrives": "true",
                        "supportsAllDrives": "true",
                        "pageSize": "1000",
                    }
                    if page_token:
                        params["pageToken"] = page_token
                    response = self._send(
                        session, "GET", f"{DRIVE}/files", headers=headers, params=params
                    )
                    self._check_drive(response)
                    body = _json_object(response)
                    try:
                        for file in body.get("files", []):
                            children.append(_drive_file(file))
                    except (KeyError, TypeError) as err:
                        raise GoogleError("unavailable") from err
                    page_token = body.get("nextPageToken")
                    if not page_token:
                        break
                return children
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    # --- the comment write surface (D-47) ----------------------------------------------
    # These carry the TENANT account's minted token, like the reads, so a comment is
    # written as the account the files are shared with, never the deployment's.

    async def list_comments(self, email: str, file_id: str) -> list[DriveComment]:
        def call(token: str) -> list[DriveComment]:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                comments: list[DriveComment] = []
                page_token = None
                while True:
                    params = {
                        "fields": "nextPageToken,comments(id,content,author)",
                        "supportsAllDrives": "true",
                        "pageSize": "100",
                    }
                    if page_token:
                        params["pageToken"] = page_token
                    response = self._send(
                        session,
                        "GET",
                        f"{DRIVE}/files/{quote(file_id, safe='')}/comments",
                        headers=headers,
                        params=params,
                    )
                    self._check_drive(response)
                    body = _json_object(response)
                    try:
                        for comment in body.get("comments", []):
                            comments.append(
                                DriveComment(
                                    comment["id"],
                                    comment.get("content", ""),
                                    bool((comment.get("author") or {}).get("me", False)),
                                )
                            )
                    except (KeyError, TypeError) as err:
                        raise GoogleError("unavailable") from err
                    page_token = body.get("nextPageToken")
                    if not page_token:
                        break
                return comments
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def create_comment(self, email: str, file_id: str, content: str) -> str:
        def call(token: str) -> str:
            session = self._drive_session_for_call()
            try:
                response = self._send(
                    session,
                    "POST",
                    f"{DRIVE}/files/{quote(file_id, safe='')}/comments",
                    headers={"Authorization": f"Bearer {token}"},
                    params={"fields": "id", "supportsAllDrives": "true"},
                    json={"content": content},
                )
                self._check_drive(response)
                try:
                    return _json_object(response)["id"]
                except (KeyError, TypeError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    # --- the Sheet append write surface (D-48) -----------------------------------------
    # These carry the TENANT account's minted token, like the reads and the comment, so a
    # row is appended as the account the Sheet is shared with, never the deployment's.

    async def read_sheet(
        self,
        email: str,
        file_id: str,
        tab: str,
        header_only: bool = False,
        header_at: HeaderAt | None = None,
    ) -> SheetTab:
        def call(token: str) -> SheetTab:
            session = self._drive_session_for_call()
            try:
                response = self._send(
                    session,
                    "GET",
                    f"{SHEETS}/spreadsheets/{quote(file_id, safe='')}",
                    headers={"Authorization": f"Bearer {token}"},
                    params={
                        "ranges": _tab_range(tab, header_only, header_at),
                        # The formats are asked for only with the whole tab: a header
                        # check has no data cells to read them from.
                        "fields": "sheets(properties(sheetId,title),data.rowData.values"
                        + (
                            ".formattedValue)"
                            if header_only
                            else "(formattedValue,effectiveValue.numberValue,"
                            "effectiveFormat.numberFormat,userEnteredFormat.numberFormat))"
                        ),
                    },
                )
                self._check_drive(response)
                body = _json_object(response)
                try:
                    for sheet in body.get("sheets", []):
                        props = sheet["properties"]
                        if props["title"] != tab:
                            continue
                        rows = (sheet.get("data") or [{}])[0].get("rowData", [])
                        return _sheet_tab(int(props["sheetId"]), rows, header_only, header_at)
                except (KeyError, TypeError, IndexError, ValueError) as err:
                    raise GoogleError("unavailable") from err
                raise GoogleError("refused", f"The Sheet has no tab named '{tab}'.", status=400)
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def list_sheet_tabs(self, email: str, file_id: str) -> list[str]:
        def call(token: str) -> list[str]:
            session = self._drive_session_for_call()
            try:
                response = self._send(
                    session,
                    "GET",
                    f"{SHEETS}/spreadsheets/{quote(file_id, safe='')}",
                    headers={"Authorization": f"Bearer {token}"},
                    params={"fields": "sheets.properties.title"},
                )
                self._check_drive(response)
                body = _json_object(response)
                try:
                    return [sheet["properties"]["title"] for sheet in body.get("sheets", [])]
                except (KeyError, TypeError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def search_sheet_metadata(
        self, email: str, file_id: str, key: str, value: str
    ) -> list[SheetMetadata]:
        def call(token: str) -> list[SheetMetadata]:
            session = self._drive_session_for_call()
            try:
                response = self._send(
                    session,
                    "POST",
                    f"{SHEETS}/spreadsheets/{quote(file_id, safe='')}/developerMetadata:search",
                    headers={"Authorization": f"Bearer {token}"},
                    json={
                        "dataFilters": [
                            {
                                "developerMetadataLookup": {
                                    "metadataKey": key,
                                    "metadataValue": value,
                                }
                            }
                        ]
                    },
                )
                self._check_drive(response)
                body = _json_object(response)
                try:
                    found = []
                    for match in body.get("matchedDeveloperMetadata", []):
                        meta = match["developerMetadata"]
                        dim = (meta.get("location") or {}).get("dimensionRange") or {}
                        found.append(
                            SheetMetadata(
                                int(meta["metadataId"]),
                                meta.get("metadataKey", ""),
                                meta.get("metadataValue", ""),
                                int(dim.get("startIndex", 0)),
                            )
                        )
                    return found
                except (KeyError, TypeError, ValueError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def append_sheet_row(
        self,
        email: str,
        file_id: str,
        sheet_id: int,
        row: list[str | int | float | SheetDate],
        row_index: int,
        key: str,
        value: str,
        first_column: str = "A",
        keep_formats: dict[int, dict] | None = None,
    ) -> str:
        def call(token: str) -> str:
            session = self._drive_session_for_call()
            try:
                # One batchUpdate: Google applies its requests together atomically, so the
                # row and its marker land together or not at all — a lost response cannot
                # leave an unmarked row a retry would append again. Each cell's type is the
                # typed ExtendedValue union: stringValue lands literally (only formulaValue
                # becomes a formula), numberValue keeps a model's JSON number a number.
                cells = [{}] * column_index(first_column) + [_cell_data(v) for v in row]
                fields = "userEnteredValue"
                if any(isinstance(v, SheetDate) for v in row):
                    # The mask covers every cell sent, so the others carry the formats
                    # they already have or Google would clear them.
                    fields += ",userEnteredFormat.numberFormat"
                    for i, number_format in (keep_formats or {}).items():
                        if i < len(cells) and "userEnteredFormat" not in cells[i]:
                            cells[i] = {
                                **cells[i],
                                "userEnteredFormat": {"numberFormat": number_format},
                            }
                response = self._send(
                    session,
                    "POST",
                    f"{SHEETS}/spreadsheets/{quote(file_id, safe='')}:batchUpdate",
                    headers={"Authorization": f"Bearer {token}"},
                    json={
                        "requests": [
                            {
                                "appendCells": {
                                    "sheetId": sheet_id,
                                    "rows": [{"values": cells}],
                                    "fields": fields,
                                }
                            },
                            {
                                "createDeveloperMetadata": {
                                    "developerMetadata": {
                                        "metadataKey": key,
                                        "metadataValue": value,
                                        "visibility": "DOCUMENT",
                                        "location": {
                                            "dimensionRange": {
                                                "sheetId": sheet_id,
                                                "dimension": "ROWS",
                                                "startIndex": row_index,
                                                "endIndex": row_index + 1,
                                            }
                                        },
                                    }
                                }
                            },
                        ]
                    },
                )
                self._check_drive(response)
                try:
                    replies = _json_object(response)["replies"]
                    created = replies[1]["createDeveloperMetadata"]["developerMetadata"]
                    return str(created["metadataId"])
                except (KeyError, TypeError, IndexError, ValueError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    # --- the create-from-template write surface (D-49) ---------------------------------
    # These carry the TENANT account's minted token, like the reads and the other writes, so
    # a new Doc is created as the account the template and folder are shared with.

    async def copy_file(
        self, email: str, template_id: str, folder_id: str, title: str, key: str, value: str
    ) -> DriveFile:
        def call(token: str) -> DriveFile:
            session = self._drive_session_for_call()
            try:
                # The marker appProperty lands in the same request as the copy, so a lost
                # response never leaves an unmarked copy a retry would make again.
                response = self._send(
                    session,
                    "POST",
                    f"{DRIVE}/files/{quote(template_id, safe='')}/copy",
                    headers={"Authorization": f"Bearer {token}"},
                    params={"fields": "id,name,mimeType,webViewLink", "supportsAllDrives": "true"},
                    json={
                        "name": title,
                        "parents": [folder_id],
                        "appProperties": {key: value},
                    },
                )
                self._check_drive(response)
                try:
                    return _drive_file(_json_object(response))
                except (KeyError, TypeError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def search_app_properties(
        self, email: str, folder_id: str, drive_id: str, key: str, value: str
    ) -> list[DriveFile]:
        def call(token: str) -> list[DriveFile]:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                found: list[DriveFile] = []
                page_token = None
                while True:
                    params = {
                        "q": (
                            f"'{folder_id}' in parents and trashed=false and "
                            f"appProperties has {{ key='{key}' and value='{value}' }}"
                        ),
                        "corpora": "drive",
                        "driveId": drive_id,
                        "fields": "nextPageToken,files(id,name,mimeType,webViewLink)",
                        "includeItemsFromAllDrives": "true",
                        "supportsAllDrives": "true",
                        "pageSize": "1000",
                    }
                    if page_token:
                        params["pageToken"] = page_token
                    response = self._send(
                        session, "GET", f"{DRIVE}/files", headers=headers, params=params
                    )
                    self._check_drive(response)
                    body = _json_object(response)
                    try:
                        for file in body.get("files", []):
                            found.append(_drive_file(file))
                    except (KeyError, TypeError) as err:
                        raise GoogleError("unavailable") from err
                    page_token = body.get("nextPageToken")
                    if not page_token:
                        break
                return found
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def fill_doc(
        self,
        email: str,
        file_id: str,
        replacements: list[tuple[str, str]],
        file_type: str = "",
    ) -> None:
        def call(token: str) -> None:
            session = self._drive_session_for_call()
            try:
                # One replaceAllText per replacement, in order, literal text (no markup
                # interpretation): the create write's two passes — blank forms to sentinels,
                # sentinels to values. A string no longer present is a no-op, so a retry
                # fills only what is left. ``replaceAllText`` takes no segment or header
                # setting: its reference says only "all instances of text matching a
                # criteria" and, without ``tabsCriteria``, every tab. Whether that reaches
                # headers and footers is not stated there, so the create write reads every
                # segment after the fill and refuses while a blank is left. Slides takes the
                # same request.
                response = self._send(
                    session,
                    "POST",
                    f"{_text_file_url(file_id, file_type)}:batchUpdate",
                    headers={"Authorization": f"Bearer {token}"},
                    json={
                        "requests": [
                            {
                                "replaceAllText": {
                                    "containsText": {"text": old, "matchCase": True},
                                    "replaceText": new,
                                }
                            }
                            for old, new in replacements
                        ]
                    },
                )
                self._check_drive(response)
                _json_object(response)
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def read_template_text(self, email: str, file_id: str, file_type: str = "") -> str:
        def call(token: str) -> str:
            session = self._drive_session_for_call()
            try:
                response = self._send(
                    session,
                    "GET",
                    _text_file_url(file_id, file_type),
                    headers={"Authorization": f"Bearer {token}"},
                    params={"fields": "slides,layouts,masters"}
                    if file_type == SLIDES
                    else {"includeTabsContent": "true", "fields": "tabs"},
                )
                self._check_drive(response)
                body = _json_object(response)
                try:
                    if file_type == SLIDES:
                        return deck_template_text(body)
                    return "\n".join(_doc_segment_texts(body.get("tabs", [])))
                except (KeyError, TypeError, AttributeError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def read_doc(
        self, email: str, file_id: str, *, suggestions: bool = False, count_tabs: bool = False
    ) -> DocRead:
        """Always the inline suggestions view, the one whose indexes batchUpdate takes;
        Google's default view depends on the caller's access. ``suggestions`` only words
        the view-only refusal."""

        def call(token: str) -> DocRead:
            session = self._drive_session_for_call()
            try:
                params = {
                    "fields": "documentId,title,revisionId,body.content",
                    "suggestionsViewMode": "SUGGESTIONS_INLINE",
                }
                if count_tabs:
                    # Google then puts the body under its tab, so one read has both.
                    params["includeTabsContent"] = "true"
                    params["fields"] = (
                        "documentId,title,revisionId,tabs(tabProperties(tabId),"
                        "childTabs(tabProperties(tabId)),documentTab(body(content)))"
                    )
                params["fields"] += ",suggestionsViewMode"
                response = self._send(
                    session,
                    "GET",
                    f"{DOCS}/documents/{quote(file_id, safe='')}",
                    headers={"Authorization": f"Bearer {token}"},
                    params=params,
                )
                self._check_view_only(
                    session, email, token, file_id, response, suggestions=suggestions
                )
                self._check_drive(response)
                body = _json_object(response)
                try:
                    doc_body, tabs = body.get("body", {}), 1
                    if count_tabs and "tabs" in body:
                        doc_body = body["tabs"][0]["documentTab"]["body"]
                        tabs = sum(1 + len(tab.get("childTabs", [])) for tab in body["tabs"])
                    paragraphs, foreign, tables = _doc_body(doc_body)
                    original = _original_index_of(doc_body)
                    insertions, deletions = _doc_pending(doc_body, original)
                    # Google leaves the revisionId out for an account that can only view.
                    if "revisionId" not in body and "documentId" in body:
                        raise view_only_error(email, suggestions=suggestions)
                    view = body.get("suggestionsViewMode", "SUGGESTIONS_INLINE")
                    if view != "SUGGESTIONS_INLINE":
                        # Another view's indexes would put a write in the wrong place.
                        raise GoogleError("unavailable")
                    return DocRead(
                        revision_id=str(body["revisionId"]),
                        title=str(body.get("title", "")),
                        paragraphs=paragraphs,
                        foreign=foreign,
                        tables=tables,
                        insertions=insertions,
                        deletions=deletions,
                        segments=_doc_segments(doc_body.get("content", []), original),
                        tabs=tabs,
                    )
                except (KeyError, TypeError, ValueError, AttributeError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    def _check_view_only(
        self,
        session: requests.Session,
        email: str,
        token: str,
        file_id: str,
        refused: requests.Response,
        *,
        suggestions: bool,
    ) -> None:
        """Google refuses the suggestions view (403 or 404) to an account that may only
        view the Doc. A plain read that works says so; one that is refused too leaves the
        first refusal to ``_check_drive``; one that fails in passing is raised, to be retried."""
        if refused.status_code not in (403, 404):
            return
        reason = _drive_reason(refused) if refused.status_code == 403 else None
        if reason in DRIVE_QUOTA_REASONS or reason in DRIVE_DISABLED_REASONS:
            return
        # The account's local part names the tenant's account; never the Doc's title or text.
        log.warning(
            "google docs suggestions view refused account=%s status=%s reason=%s",
            email.partition("@")[0],
            refused.status_code,
            reason,
        )
        plain = self._send(
            session,
            "GET",
            f"{DOCS}/documents/{quote(file_id, safe='')}",
            headers={"Authorization": f"Bearer {token}"},
            params={"fields": "documentId"},
        )
        if plain.status_code not in (403, 404):
            self._check_drive(plain)
            raise view_only_error(email, suggestions=suggestions)

    async def replace_doc_section(
        self, email: str, file_id: str, required_revision_id: str, edits: list[DocEdit]
    ) -> str:
        await self._section_batch_update(email, file_id, required_revision_id, edits, False)
        return file_id

    async def suggest_doc_section(
        self, email: str, file_id: str, required_revision_id: str, edits: list[DocEdit]
    ) -> tuple[str, ...]:
        body = await self._section_batch_update(email, file_id, required_revision_id, edits, True)
        return _suggestion_ids(body)

    async def _section_batch_update(
        self,
        email: str,
        file_id: str,
        required_revision_id: str,
        edits: list[DocEdit],
        suggest: bool,
    ) -> dict:
        def call(token: str) -> dict:
            session = self._drive_session_for_call()
            try:
                # Each edit inserts its new text first, so the new paragraphs take the style
                # at the index, then deletes the old range at its shifted position (the caller
                # passes the shifted indices). Every inserted range has its bold and underline
                # switched off, so a new line never takes the marker's look; an empty part has
                # no paragraph to inherit from, so its range is also normalised to NORMAL_TEXT
                # with its bullets cleared. The writeControl locks the
                # batchUpdate to the read revision: a Doc that moved answers 400
                # (``_is_revision_mismatch``) and nothing is written. A suggestion (D-54) sends the
                # same requests with ``writeMode: SUGGEST``.
                requests: list[dict] = []
                for edit in in_write_order(edits):
                    if edit.insert_text:
                        requests.append(
                            {
                                "insertText": {
                                    "location": {"index": edit.insert_index},
                                    "text": edit.insert_text,
                                }
                            }
                        )
                    if edit.delete_end > edit.delete_start:
                        requests.append(
                            {
                                "deleteContentRange": {
                                    "range": {
                                        "startIndex": edit.delete_start,
                                        "endIndex": edit.delete_end,
                                    }
                                }
                            }
                        )
                    if edit.style_end > edit.style_start:
                        style_range = {"startIndex": edit.style_start, "endIndex": edit.style_end}
                        if edit.paragraphs:
                            requests.append(
                                {
                                    "updateParagraphStyle": {
                                        "range": style_range,
                                        "paragraphStyle": {"namedStyleType": "NORMAL_TEXT"},
                                        "fields": "namedStyleType",
                                    }
                                }
                            )
                            requests.append({"deleteParagraphBullets": {"range": style_range}})
                        requests.append(
                            {
                                "updateTextStyle": {
                                    "range": style_range,
                                    "textStyle": {"bold": False, "underline": False},
                                    "fields": "bold,underline",
                                }
                            }
                        )
                write_control = {"requiredRevisionId": required_revision_id}
                if suggest:
                    write_control["writeMode"] = "SUGGEST"
                response = self._send(
                    session,
                    "POST",
                    f"{DOCS}/documents/{quote(file_id, safe='')}:batchUpdate",
                    headers={"Authorization": f"Bearer {token}"},
                    json={"requests": requests, "writeControl": write_control},
                )
                if response.status_code == 400 and _is_revision_mismatch(response):
                    raise GoogleError(
                        "revision_mismatch",
                        "The document changed since this write was drafted.",
                        status=400,
                    )
                if response.status_code == 400:
                    # Never Google's message: it can quote the document. The account's local
                    # part names the tenant's service account.
                    log.warning(
                        "google docs write refused account=%s status=%s google_status=%s reason=%s",
                        email.partition("@")[0],
                        response.status_code,
                        _error_field(response, "status"),
                        _drive_reason(response),
                    )
                self._check_drive(response)
                return _json_object(response)
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def _drive_json[T](
        self, email: str, method: str, url: str, parse: Callable[[dict], T], **kwargs: Any
    ) -> T:
        """One request with the account's token, and what ``parse`` makes of the answer."""

        def call(token: str) -> T:
            session = self._drive_session_for_call()
            try:
                headers = {"Authorization": f"Bearer {token}"}
                response = self._send(session, method, url, headers=headers, **kwargs)
                self._check_drive(response)
                try:
                    return parse(_json_object(response))
                except (KeyError, TypeError, ValueError, AttributeError, IndexError) as err:
                    raise GoogleError("unavailable") from err
            finally:
                if self._drive_session is None:
                    session.close()

        return await self._with_token(DRIVE_CONNECTOR, email, call)

    async def read_deck(self, email: str, file_id: str) -> DeckRead:
        def parse(body: dict) -> DeckRead:
            # Google leaves the revision out for an account that can only view.
            if "revisionId" not in body and "presentationId" in body:
                raise view_only_deck_error(email)
            return DeckRead(str(body["revisionId"]), parse_slides(body))

        return await self._drive_json(
            email,
            "GET",
            _text_file_url(file_id, SLIDES),
            parse,
            params={"fields": "presentationId,revisionId,slides(objectId,pageElements)"},
        )

    async def replace_slide_text(
        self, email: str, file_id: str, revision_id: str, slide_id: str, old: str, new: str
    ) -> int:
        def parse(body: dict) -> int:
            return int(body["replies"][0].get("replaceAllText", {}).get("occurrencesChanged", 0))

        replace_text = {
            "containsText": {"text": old, "matchCase": True},
            "replaceText": new,
            "pageObjectIds": [slide_id],
        }
        return await self._drive_json(
            email,
            "POST",
            f"{_text_file_url(file_id, SLIDES)}:batchUpdate",
            parse,
            json={
                "requests": [{"replaceAllText": replace_text}],
                "writeControl": {"requiredRevisionId": revision_id},
            },
        )

    async def read_form(self, email: str, form_id: str) -> GoogleForm:
        url = f"{FORMS}/forms/{quote(form_id, safe='')}"
        return await self._drive_json(email, "GET", url, parse_form)

    async def list_form_answers(
        self, email: str, form_id: str, since: datetime | None, most: int
    ) -> tuple[list[FormAnswer], bool]:
        params = {"pageSize": str(min(most, FORM_PAGE_SIZE))}
        if since is not None:
            params |= _sent_since(since)
        found: list[FormAnswer] = []
        complete = True
        async for page, more in self._form_answer_pages(email, form_id, params):
            found += page
            if len(found) >= most:
                complete = not more and len(found) == most
                break
        return found[:most], complete

    async def _form_answer_pages(
        self, email: str, form_id: str, params: dict[str, str]
    ) -> AsyncIterator[tuple[list[FormAnswer], bool]]:
        """Each page of a form's answers, and whether another follows."""

        def parse(body: dict) -> tuple[list[FormAnswer], str]:
            page = [parse_answer(answer) for answer in body.get("responses", [])]
            return page, body.get("nextPageToken", "")

        url = f"{FORMS}/forms/{quote(form_id, safe='')}/responses"
        following = ""
        while True:
            asked = {**params, "pageToken": following} if following else params
            page, following = await self._drive_json(email, "GET", url, parse, params=asked)
            yield page, bool(following)
            if not following:
                return

    async def list_answer_times(
        self, email: str, form_id: str, since: datetime
    ) -> dict[str, datetime]:
        fields = "responses(responseId,createTime,lastSubmittedTime),nextPageToken"
        params = {"pageSize": str(FORM_PAGE_SIZE), "fields": fields, **_sent_since(since)}
        pages = self._form_answer_pages(email, form_id, params)
        return {answer.id: answer.sent_at async for page, _ in pages for answer in page}

    async def read_form_answer(self, email: str, form_id: str, answer_id: str) -> FormAnswer:
        answers = f"{FORMS}/forms/{quote(form_id, safe='')}/responses"
        return await self._drive_json(
            email, "GET", f"{answers}/{quote(answer_id, safe='')}", parse_answer
        )


def _sent_since(since: datetime) -> dict[str, str]:
    return {"filter": f"timestamp >= {since.astimezone(UTC):%Y-%m-%dT%H:%M:%SZ}"}


SUGGESTION_NOT_SAVED_TEXT = "Google did not save the suggestion."
_SUGGESTION_ID_KEYS = (
    "createdSuggestionIds",
    "updatedSummarySuggestionIds",
    "updatedSuggestionIds",
)


def _suggestion_ids(body: dict) -> tuple[str, ...]:
    """The suggestion IDs a SUGGEST batchUpdate created or updated, in the order Google
    listed them (D-54). Raises ``GoogleError`` (``refused``) unless at least one was saved and
    every ``commentUpdateState`` Google reports is ``ALL_SAVED`` (or absent): the text may
    commit while the suggestion fails to save, and that is not done."""
    found: list[str] = []
    states = [body.get("commentUpdateState")]
    for entry in body.get("suggestionResponses") or []:
        if not isinstance(entry, dict):
            continue
        states.append(entry.get("commentUpdateState"))
        for key in _SUGGESTION_ID_KEYS:
            for suggestion_id in entry.get(key) or []:
                if isinstance(suggestion_id, str) and suggestion_id not in found:
                    found.append(suggestion_id)
    if not found or any(state not in (None, "ALL_SAVED") for state in states):
        raise GoogleError("refused", SUGGESTION_NOT_SAVED_TEXT, status=400)
    return tuple(found)


_REVISION_MOVED = re.compile(r"does\s+not\s+match\s+the\s+latest\s+revision", re.IGNORECASE)


def _error_field(response: requests.Response, field: str) -> str | None:
    """A string field of an error body's ``error`` object, or None."""
    try:
        value = response.json()["error"][field]
    except (ValueError, KeyError, TypeError):
        return None
    return value if isinstance(value, str) else None


def _is_revision_mismatch(response: requests.Response) -> bool:
    """A Docs batchUpdate 400 whose body says the required revision no longer holds, as Google
    answers a moved Doc: ``FAILED_PRECONDITION`` / ``failedPrecondition``, or a message saying
    the revision does not match the latest one."""
    return (
        _error_field(response, "status") == "FAILED_PRECONDITION"
        or _drive_reason(response) == "failedPrecondition"
        or _REVISION_MOVED.search(_error_field(response, "message") or "") is not None
    )


def _structural_text(content: list) -> str:
    """The text of a list of structural elements: paragraph runs joined within a paragraph,
    table cells and tables of contents walked, one line per paragraph."""
    lines: list[str] = []
    for element in content:
        if "paragraph" in element:
            runs = element["paragraph"].get("elements", [])
            lines.append(
                "".join(r.get("textRun", {}).get("content", "") for r in runs).rstrip("\n")
            )
        elif "table" in element:
            for row in element["table"].get("tableRows", []):
                for cell in row.get("tableCells", []):
                    lines.append(_structural_text(cell.get("content", [])))
        elif "tableOfContents" in element:
            lines.append(_structural_text(element["tableOfContents"].get("content", [])))
    return "\n".join(lines)


def _doc_segment_texts(tabs: list) -> list[str]:
    """The text of the body, every header, every footer and every footnote of each tab
    (child tabs included), each as one string."""
    texts: list[str] = []
    for tab in tabs:
        doc_tab = tab.get("documentTab", {})
        texts.append(_structural_text(doc_tab.get("body", {}).get("content", [])))
        for key in ("headers", "footers", "footnotes"):
            for segment in doc_tab.get(key, {}).values():
                texts.append(_structural_text(segment.get("content", [])))
        texts.extend(_doc_segment_texts(tab.get("childTabs", [])))
    return texts


def _inserted(run: dict) -> bool:
    """Whether a text run is text a pending suggestion inserts (D-54)."""
    return bool(run.get("textRun", {}).get("suggestedInsertionIds"))


def _body_runs(content: list):
    """Every run of a body's paragraphs in document order, table cells included."""
    for element in content:
        if "paragraph" in element:
            yield from element["paragraph"].get("elements", [])
        elif "table" in element:
            for row in element["table"].get("tableRows", []):
                for cell in row.get("tableCells", []):
                    yield from _body_runs(cell.get("content", []))


def _original_index_of(body: dict):
    """A function from an index of the inline suggestions view to the index the same place had
    before any pending suggestion: the view holds the inserted text, so every index after an
    insertion is shifted by its length (D-54)."""
    spans = [
        (int(run.get("startIndex", 0)), int(run["endIndex"]))
        for run in _body_runs(body.get("content", []))
        if _inserted(run) and "endIndex" in run
    ]

    def original(index: int) -> int:
        return index - sum(max(0, min(end, index) - start) for start, end in spans)

    return original


def _doc_pending(
    body: dict, original
) -> tuple[tuple[DocSuggestedText, ...], tuple[DocSuggestedText, ...]]:
    """The text pending suggestions insert and the text they delete, each in document order and
    at the index it had before any suggestion (D-54). A run counts once however many suggestion
    IDs it carries. Style-only suggestions are not listed."""
    inserted: list[DocSuggestedText] = []
    deleted: list[DocSuggestedText] = []
    for run in _body_runs(body.get("content", [])):
        text_run = run.get("textRun")
        if text_run is None:
            continue
        at = original(int(run.get("startIndex", 0)))
        content = str(text_run.get("content", ""))
        if text_run.get("suggestedInsertionIds"):
            ids = tuple(str(i) for i in text_run["suggestedInsertionIds"])
            inserted.append(DocSuggestedText(ids, content, at))
        elif text_run.get("suggestedDeletionIds"):
            ids = tuple(str(i) for i in text_run["suggestedDeletionIds"])
            deleted.append(DocSuggestedText(ids, content, at))
    return tuple(inserted), tuple(deleted)


def _doc_segments(content: list, original, cell: bool = False) -> tuple[DocSegment, ...]:
    """A body's text as unbroken stretches, as it was before any pending suggestion (D-62).
    A table, a table of contents or a section break ends a stretch, and each table cell is
    stretches of its own; a table of contents is generated, so its text is left out."""
    found: list[DocSegment] = []
    joined = False
    for element in content:
        if "paragraph" not in element:
            joined = False
            for row in element.get("table", {}).get("tableRows", []):
                for one in row.get("tableCells", []):
                    found += _doc_segments(one.get("content", []), original, cell=True)
            continue
        at = int(element.get("startIndex", 0))
        for run in element["paragraph"].get("elements", []):
            content_text = str(run.get("textRun", {}).get("content", ""))
            first = int(run.get("startIndex", at))
            at = int(run.get("endIndex", first + (utf16_len(content_text) or 1)))
            if _inserted(run):
                continue
            start = original(first)
            if "textRun" in run:
                text = content_text.replace(GOOGLE_OBJECT_CHAR, OBJECT_MARK)
            else:
                text = OBJECT_MARK * (original(at) - start)
            last = found[-1] if joined else None
            if last is not None and last.start_index + utf16_len(last.text) == start:
                found[-1] = last._replace(text=last.text + text)
            else:
                found.append(DocSegment(start, text, cell))
            joined = True
    return tuple(found)


_FOREIGN_WORDS = {
    "inlineObjectElement": "an image",
    "person": "a person chip",
    "dateElement": "a date chip",
    "dropdown": "a dropdown",
    "richLink": "a link or file chip",
    "pageBreak": "a page break",
    "columnBreak": "a column break",
    "equation": "an equation",
    "footnoteReference": "a footnote",
    "autoText": "a page number or other automatic text",
    "horizontalRule": "a horizontal line",
    "sectionBreak": "a section break",
    "tableOfContents": "a table of contents",
}


def _foreign_words(element: dict) -> str:
    """What a person calls an element that is not text. A kind Google adds later, or one it
    only marks inside a text run (``GOOGLE_OBJECT_CHAR``), has no name here and still counts."""
    found = (words for kind, words in _FOREIGN_WORDS.items() if kind in element)
    return next(found, "something other than text")


def _doc_body(
    body: dict,
) -> tuple[tuple[DocParagraph, ...], tuple[DocForeign, ...], tuple[DocTable, ...]]:
    """A Doc body's structural elements as paragraphs, foreign ranges and tables: each
    paragraph's text (its text runs joined), its named style, whether its text is wholly bold
    or underlined, whether it is a horizontal line, and its UTF-16 start/end index; a table
    becomes a ``DocTable`` of its cells' text and ranges; anything else, between paragraphs or in
    one (a ``GOOGLE_OBJECT_CHAR`` in a text run too), contributes its index range to ``foreign``
    and no text, so a section overlapping it is refused (D-50). An image that floats beside a
    paragraph has no index of its own: it counts over its paragraph, which it is deleted with.

    The Doc is read as it was before any pending suggestion (D-54): the text suggestions insert
    is left out and every index is the one it had without them. A paragraph made only of
    inserted text is not a paragraph of the Doc; a paragraph whose closing newline is inserted
    (a suggestion that splits it) is joined to the next, which holds the original newline and
    its style."""
    original = _original_index_of(body)
    paragraphs: list[DocParagraph] = []
    foreign: list[DocForeign] = []
    tables: list[DocTable] = []
    # A paragraph whose closing newline a suggestion inserts, waiting for the paragraph that
    # holds the original one: its text, the styles of its runs, whether it is a line, its start.
    carry: tuple[str, list[tuple[bool, bool]], bool, int] | None = None
    carry_end = 0

    def emit(text, styled, rule, named, start, end) -> None:
        paragraphs.append(
            DocParagraph(
                text=text,
                style=named,
                start_index=start,
                end_index=end,
                bold=bool(styled) and all(b for b, _ in styled),
                underline=bool(styled) and all(u for _, u in styled),
                rule=rule,
            )
        )

    for element in body.get("content", []):
        start = int(element.get("startIndex", 0))
        end = int(element["endIndex"])
        paragraph = element.get("paragraph")
        if paragraph is None:
            if carry is not None:
                emit(carry[0], carry[1], carry[2], "NORMAL_TEXT", carry[3], carry_end)
                carry = None
            if "table" in element:
                tables.append(
                    _doc_table(element["table"], original(start), original(end), original)
                )
            else:
                foreign.append(DocForeign(original(start), original(end), _foreign_words(element)))
            continue
        text = ""
        styled: list[tuple[bool, bool]] = []
        rule = False
        elements = paragraph.get("elements", [])
        kept = [run for run in elements if not _inserted(run)]
        if elements and not kept:
            continue
        for run in kept:
            if "textRun" in run:
                raw = run["textRun"].get("content", "")
                at = int(run.get("startIndex", start))
                for mark in re.finditer(GOOGLE_OBJECT_CHAR, raw):
                    index = original(at + utf16_len(raw[: mark.start()]))
                    foreign.append(DocForeign(index, index + 1, _foreign_words(run)))
                content = raw.replace(GOOGLE_OBJECT_CHAR, "")
                text += content
                if content.strip():
                    style = run["textRun"].get("textStyle", {})
                    # A link is shown underlined by Docs without the owner underlining it:
                    # it does not count as underline.
                    styled.append(
                        (
                            bool(style.get("bold")),
                            bool(style.get("underline")) and "link" not in style,
                        )
                    )
            elif "horizontalRule" in run:
                rule = True
            else:
                at, to = int(run.get("startIndex", start)), int(run.get("endIndex", end))
                foreign.append(DocForeign(original(at), original(to), _foreign_words(run)))
        if paragraph.get("positionedObjectIds") or paragraph.get("suggestedPositionedObjectIds"):
            foreign.append(DocForeign(original(start), original(end), "an image"))
        first = original(start)
        if carry is not None:
            text, styled, rule, first = (
                carry[0] + text,
                carry[1] + styled,
                carry[2] or rule,
                carry[3],
            )
            carry = None
        if len(kept) < len(elements) and not text.endswith("\n"):
            carry, carry_end = (text, styled, rule, first), original(end)
            continue
        named = paragraph.get("paragraphStyle", {}).get("namedStyleType", "NORMAL_TEXT")
        emit(text, styled, rule, named, first, original(end))
    if carry is not None:
        emit(carry[0], carry[1], carry[2], "NORMAL_TEXT", carry[3], carry_end)
    return tuple(paragraphs), tuple(foreign), tuple(tables)


def _cell_why(content: list) -> str:
    """What stops a table cell being plain text, or "" when it is one paragraph of text runs:
    several paragraphs, or the element that is not text (D-50)."""
    if len(content) != 1 or "paragraph" not in content[0]:
        return "several paragraphs" if len(content) > 1 else "something other than text"
    for run in content[0]["paragraph"].get("elements", []):
        if "textRun" not in run or GOOGLE_OBJECT_CHAR in run["textRun"].get("content", ""):
            return _foreign_words(run)
    return ""


def _doc_table(table: dict, start: int, end: int, original) -> DocTable:
    """A table element as rows of cells. A cell's editable range is its one paragraph's text,
    without the paragraph's final newline; a cell with several paragraphs, an inline image or
    any other element than text is not ``plain`` and says why (D-50). ``start`` and ``end`` are
    already as the Doc had them before any pending suggestion, and ``original`` maps the cells'
    indices the same way (D-54); inserted text is not the cell's text."""
    rows: list[tuple[DocCell, ...]] = []
    for row in table.get("tableRows", []):
        cells: list[DocCell] = []
        for cell in row.get("tableCells", []):
            content = cell.get("content", [])
            why = _cell_why(content)
            if not why:
                para = content[0]
                text = "".join(
                    run["textRun"].get("content", "")
                    for run in para["paragraph"].get("elements", [])
                    if not _inserted(run)
                )
                cells.append(
                    DocCell(
                        text=text.removesuffix("\n"),
                        start_index=original(int(para.get("startIndex", 0))),
                        end_index=original(int(para["endIndex"]) - 1),
                    )
                )
            else:
                first = original(int(content[0].get("startIndex", 0))) if content else 0
                last = original(int(content[-1]["endIndex"]) - 1) if content else 0
                cells.append(DocCell("", first, last, plain=False, why=why))
        rows.append(tuple(cells))
    return DocTable(start, end, tuple(rows))


def _split_doc_paragraphs(text: str) -> list[dict]:
    """Inserted text as the paragraphs a Docs insertText makes: one per line, each ending
    in a newline, normal text (the heading is kept separately). A trailing newline does not
    make an empty paragraph; an interior blank line does."""
    pieces = text.split("\n")
    if pieces and pieces[-1] == "":
        pieces.pop()
    return [{"text": piece + "\n", "style": "NORMAL_TEXT"} for piece in pieces]


def u16_slice(text: str, start: int, end: int | None = None) -> str:
    """A substring by UTF-16 code-unit offset, the unit Google Docs indexes by."""
    units = text.encode("utf-16-le")
    if end is None:
        end = len(units) // 2
    return units[start * 2 : end * 2].decode("utf-16-le")


def _fake_attrs(p: dict) -> dict:
    """A fake paragraph's formatting (named style, bullet, bold, underline), without its text
    and its structural markers: what an insertion at the paragraph inherits."""
    return {
        k: v
        for k, v in p.items()
        if k not in ("text", "kind", "rule", "size", "rows", "image_cells")
    }


def _fake_cell_footprint(text: str) -> int:
    """A table cell's index units: its start, its text and the paragraph's final newline."""
    return 1 + utf16_len(text) + 1


def _fake_table_size(p: dict) -> int:
    """A fake table's index units: a table with ``rows`` (lists of cell text) is laid out as
    Google does (the table, each row and each cell take one unit, each cell's paragraph its text
    and a newline); a table with only a ``size`` is opaque and keeps it."""
    if "rows" not in p:
        return int(p.get("size", 1))
    return 1 + sum(1 + sum(_fake_cell_footprint(c) for c in row) for row in p["rows"])


def _fake_table_cells(p: dict, start: int) -> list[list[tuple[int, int]]]:
    """Each cell's text range ``(start, end)`` of a fake table that starts at ``start``."""
    cells: list[list[tuple[int, int]]] = []
    idx = start + 1
    for row in p["rows"]:
        idx += 1
        row_cells: list[tuple[int, int]] = []
        for text in row:
            row_cells.append((idx + 1, idx + 1 + utf16_len(text)))
            idx += _fake_cell_footprint(text)
        cells.append(row_cells)
    return cells


def _fake_apply_edits(paragraphs: list[dict], edits: list[DocEdit]) -> list[dict]:
    """The paragraphs after Google's structural rules run a section write's edits in request
    order: insert first (the new paragraphs take the style at the insertion index), then delete
    the shifted old range (never the body's final newline), then normalise an empty part's
    inserted range to NORMAL_TEXT and clear its bullets. A table's start index refuses an
    insert. A refused request raises and changes nothing (D-50)."""
    result = paragraphs
    for edit in edits:
        if edit.insert_text:
            result = _fake_insert(result, edit.insert_index, edit.insert_text)
        if edit.delete_end > edit.delete_start:
            result = _fake_delete(result, edit.delete_start, edit.delete_end)
        if edit.style_end > edit.style_start:
            result = _fake_restyle(
                result, edit.style_start, edit.style_end, clear_bullets=edit.paragraphs
            )
    return result


def _fake_suggestion(suggestion_id: str, edits: list[DocEdit], paragraphs: list[dict]) -> dict:
    """One pending suggestion as the fake keeps it: its edits, and what the inline view shows
    of them."""
    return {
        "id": suggestion_id,
        "edits": list(edits),
        "insertions": [
            DocSuggestedText((suggestion_id,), edit.insert_text, edit.insert_index)
            for edit in reversed(edits)
            if edit.insert_text
        ],
        "deletions": [
            DocSuggestedText((suggestion_id,), text, at)
            for edit in reversed(edits)
            if edit.delete_end > edit.delete_start
            for at, text in _fake_text_runs(paragraphs, *edit.old_range)
        ],
    }


def _fake_segments(paragraphs: list[dict]) -> tuple[DocSegment, ...]:
    """The fake Doc's text as ``DocRead.segments`` lists it."""
    bounds, _, _, _ = _fake_doc_index(paragraphs)
    found: list[DocSegment] = []
    joined = False
    for p, (start, _) in zip(paragraphs, bounds):
        if p.get("kind") == "table":
            joined = False
            for row, cells in zip(
                p.get("rows", []), _fake_table_cells(p, start) if "rows" in p else []
            ):
                found += [DocSegment(at, text + "\n", True) for text, (at, _) in zip(row, cells)]
            continue
        text = (OBJECT_MARK if p.get("rule") else "") + p["text"]
        if joined:
            found[-1] = found[-1]._replace(text=found[-1].text + text)
        else:
            found.append(DocSegment(start, text))
        joined = True
    return tuple(found)


def _fake_from_inline(edits: list[DocEdit], doc: dict) -> list[DocEdit]:
    """Edits in the inline view's indexes, the only ones Google takes, in the indexes of the
    Doc without its pending suggestions, which the fake keeps its text in. They come back in
    the order the real client sends them, whatever order the caller gave."""
    insertions = [t for sg in doc.get("suggestions", []) for t in sg["insertions"]]
    moved: list[DocEdit] = []
    for edit in in_write_order(edits):
        old_start, old_end = edit.old_range
        at = edit.insert_index if old_start == old_end else old_start
        back = 0
        for run in sorted(insertions, key=lambda run: run.start_index):
            first = run.start_index + back
            if first + utf16_len(run.text) <= at:
                back += utf16_len(run.text)
            elif first < at:
                # Google would edit the suggested text, which this fake cannot hold.
                raise GoogleError("refused", "An edit inside suggested text.", status=400)
        # Every index of the edit, mapped here and not by ``DocEdit.moved``, which the caller
        # used to get there: a field it forgets must show as a write in the wrong place.
        styled = back if edit.style_end > edit.style_start else 0
        moved.append(
            edit._replace(
                insert_index=edit.insert_index - back,
                delete_start=edit.delete_start - back,
                delete_end=edit.delete_end - back,
                style_start=edit.style_start - styled,
                style_end=edit.style_end - styled,
            )
        )
    return moved


def _fake_text_runs(paragraphs: list[dict], start: int, end: int) -> list[tuple[int, str]]:
    """The text of ``[start, end)`` as the runs Google would split it into: one per paragraph
    (its newline included) or table cell the range touches, each as ``(index, text)``."""
    bounds, _, _, _ = _fake_doc_index(paragraphs)
    runs: list[tuple[int, str]] = []
    for p, (s, e) in zip(paragraphs, bounds):
        if p.get("kind") == "table":
            spans = (
                [
                    (text, ts, te)
                    for row, cells in zip(p["rows"], _fake_table_cells(p, s))
                    for text, (ts, te) in zip(row, cells)
                ]
                if "rows" in p
                else []
            )
        else:
            spans = [(p["text"], s, s + utf16_len(p["text"]))]
        for text, ts, te in spans:
            lo, hi = max(start, ts), min(end, te)
            if lo < hi:
                runs.append((lo, u16_slice(text, lo - ts, hi - ts)))
    return runs


def _fake_doc_index(paragraphs: list[dict]):
    """The fake Doc body's index model: each entry's ``(start, end)`` bound, the start index
    of every table, the foreign ranges (opaque tables and inline-image paragraphs) and the
    body's end. A table entry (``kind == "table"``) occupies its table size and is not a
    paragraph; a ``rule`` paragraph is a horizontal line (one unit for the line, one for its
    newline); an ``image`` paragraph carries an inline image (D-50)."""
    bounds: list[tuple[int, int]] = []
    table_starts: list[int] = []
    foreign: list[DocForeign] = []
    idx = 0
    for p in paragraphs:
        if p.get("kind") == "table":
            size = _fake_table_size(p)
            table_starts.append(idx)
            if "rows" not in p:
                foreign.append(DocForeign(idx, idx + size, "something other than text"))
            bounds.append((idx, idx + size))
            idx += size
        else:
            end = idx + utf16_len(p["text"]) + (1 if p.get("rule") else 0)
            if p.get("image"):
                foreign.append(DocForeign(idx, end, "an image"))
            bounds.append((idx, end))
            idx = end
    return bounds, table_starts, foreign, idx


def _fake_in_cell(paragraphs: list[dict], index: int, end: int | None = None):
    """The ``(table position, row, column, cell start)`` whose text range holds ``index`` (and
    ``end``, when given), or None. An index inside a table but outside every cell's text is
    refused: a table's structure is not editable (D-50)."""
    bounds, _, _, _ = _fake_doc_index(paragraphs)
    for pos, (p, (s, e)) in enumerate(zip(paragraphs, bounds)):
        if p.get("kind") != "table" or "rows" not in p or not (s <= index < e):
            continue
        for r, row in enumerate(_fake_table_cells(p, s)):
            for c, (ts, te) in enumerate(row):
                if ts <= index <= te and (end is None or end <= te):
                    return pos, r, c, ts
        raise GoogleError("refused", "Cannot edit a table's structure.", status=400)
    return None


def _fake_edit_cell(
    paragraphs: list[dict], pos: int, r: int, c: int, offset: int, remove: int, text: str
) -> list[dict]:
    """A copy of ``paragraphs`` whose table at ``pos`` has ``remove`` units dropped at
    ``offset`` of cell (r, c) and ``text`` inserted there."""
    if "\n" in text:
        raise GoogleError("refused", "A table cell takes one line here.", status=400)
    rows = [list(row) for row in paragraphs[pos]["rows"]]
    cell = rows[r][c]
    rows[r][c] = u16_slice(cell, 0, offset) + text + u16_slice(cell, offset + remove)
    return [*paragraphs[:pos], {**paragraphs[pos], "rows": rows}, *paragraphs[pos + 1 :]]


def _fake_insert(paragraphs: list[dict], insert_index: int, insert_text: str) -> list[dict]:
    """Google's insertText: the inserted text takes the paragraph style at the insertion
    index (lists, bold and underline included); a newline starts a new paragraph with that
    style. The text before the first newline joins the paragraph at the index, the text after
    the last newline joins its remainder. Text lands in a table cell's text; inserting at a
    table's start index, or anywhere else in a table's structure, is refused; inserting at a
    horizontal line's start index puts whole new paragraphs before it (D-50)."""
    bounds, table_starts, _, _ = _fake_doc_index(paragraphs)
    cell = _fake_in_cell(paragraphs, insert_index)
    if cell is not None:
        pos, r, c, text_start = cell
        return _fake_edit_cell(paragraphs, pos, r, c, insert_index - text_start, 0, insert_text)
    if insert_index in table_starts:
        raise GoogleError("refused", "Cannot insert text at the start of a table.", status=400)
    target = next((i for i, (s, e) in enumerate(bounds) if s <= insert_index < e), None)
    if target is None:
        raise GoogleError("refused", "Cannot insert text at that index.", status=400)
    p = paragraphs[target]
    start, _ = bounds[target]
    if p.get("rule"):
        if insert_index != start or not insert_text.endswith("\n"):
            raise GoogleError("refused", "Cannot insert text inside a line.", status=400)
        fresh = [
            {"text": line + "\n", "style": "NORMAL_TEXT"} for line in insert_text[:-1].split("\n")
        ]
        return paragraphs[:target] + fresh + paragraphs[target:]
    offset = insert_index - start
    head = u16_slice(p["text"], 0, offset)
    tail = u16_slice(p["text"], offset)
    attrs = _fake_attrs(p)
    lines = insert_text.split("\n")
    if len(lines) == 1:
        pieces = [{**attrs, "text": head + lines[0] + tail}]
    else:
        pieces = [{**attrs, "text": head + lines[0] + "\n"}]
        pieces += [{**attrs, "text": line + "\n"} for line in lines[1:-1]]
        pieces.append({**attrs, "text": lines[-1] + tail})
    return paragraphs[:target] + pieces + paragraphs[target + 1 :]


def _fake_delete(paragraphs: list[dict], delete_start: int, delete_end: int) -> list[dict]:
    """Google's deleteContentRange: remove ``[delete_start, delete_end)`` from the body,
    merging paragraphs across the range. The body's final newline cannot be deleted, so a
    range reaching the body end is refused. The range lies inside one table cell's text, or
    inside one run of text paragraphs: a range over a table or a horizontal line is refused
    (D-50)."""
    bounds, table_starts, _, body_end = _fake_doc_index(paragraphs)
    if delete_end >= body_end:
        raise GoogleError("refused", "Cannot delete the document's final newline.", status=400)
    if delete_end in table_starts and _fake_in_cell(paragraphs, delete_start, delete_end) is None:
        raise GoogleError("refused", "Cannot delete the newline before a table.", status=400)
    cell = _fake_in_cell(paragraphs, delete_start, delete_end)
    if cell is not None:
        pos, r, c, text_start = cell
        return _fake_edit_cell(
            paragraphs, pos, r, c, delete_start - text_start, delete_end - delete_start, ""
        )
    first = next((i for i, (s, e) in enumerate(bounds) if s <= delete_start < e), None)
    if first is None or not _fake_is_text(paragraphs[first]):
        raise GoogleError("refused", "Cannot delete across a table or a line.", status=400)
    last = first
    while (
        last + 1 < len(paragraphs)
        and _fake_is_text(paragraphs[last + 1])
        and bounds[last][1] < delete_end
    ):
        last += 1
    if bounds[last][1] < delete_end:
        raise GoogleError("refused", "Cannot delete across a table or a line.", status=400)
    run = paragraphs[first : last + 1]
    base = bounds[first][0]
    units = "".join(p["text"] for p in run).encode("utf-16-le")
    attrs: list[dict] = []
    for p in run:
        attrs.extend([_fake_attrs(p)] * utf16_len(p["text"]))
    lo, hi = delete_start - base, delete_end - base
    new_units = units[: lo * 2] + units[hi * 2 :]
    new_attrs = attrs[:lo] + attrs[hi:]
    result: list[dict] = []
    buf = bytearray()
    para_attrs: dict = {}
    have_attrs = False
    for cu in range(len(new_units) // 2):
        pair = new_units[cu * 2 : cu * 2 + 2]
        if not have_attrs:
            para_attrs = new_attrs[cu]
            have_attrs = True
        buf.extend(pair)
        if pair == "\n".encode("utf-16-le"):
            result.append({**para_attrs, "text": bytes(buf).decode("utf-16-le")})
            buf = bytearray()
            have_attrs = False
    if buf:
        result.append({**para_attrs, "text": bytes(buf).decode("utf-16-le")})
    return paragraphs[:first] + result + paragraphs[last + 1 :]


def _fake_is_text(p: dict) -> bool:
    """Whether a fake body entry is an ordinary text paragraph (not a table, not a line)."""
    return p.get("kind") != "table" and not p.get("rule")


def _fake_restyle(
    paragraphs: list[dict], style_start: int, style_end: int, *, clear_bullets: bool
) -> list[dict]:
    """Google's updateTextStyle (no bold, no underline) over a range, and with ``clear_bullets``
    also updateParagraphStyle (NORMAL_TEXT) and deleteParagraphBullets: every text paragraph the
    range touches loses its bold and underline, and with ``clear_bullets`` takes the named
    style and loses its bullets."""
    bounds, _, _, _ = _fake_doc_index(paragraphs)
    result: list[dict] = []
    for p, (s, e) in zip(paragraphs, bounds):
        if _fake_is_text(p) and s < style_end and e > style_start:
            p = {**p, "bold": False, "underline": False}
            if clear_bullets:
                p["style"] = "NORMAL_TEXT"
                p["bullet"] = False
        result.append(p)
    return result


def _trim_trailing_empty(values: list[str]) -> list[str]:
    end = len(values)
    while end and values[end - 1] == "":
        end -= 1
    return values[:end]


def _tab_range(tab: str, header_only: bool, header_at: HeaderAt | None = None) -> str:
    """The A1 range of the granted tab. A header check asks for the header alone: the
    recorded row's span (``C3:F3``), or the tab's first 20 rows when no place is recorded
    yet (submit's scan). The tab name is quoted (it may hold spaces) and its own single
    quotes doubled, as A1 notation asks."""
    quoted = "'" + tab.replace("'", "''") + "'"
    if not header_only:
        return quoted
    if header_at is None:
        return f"{quoted}!1:{HEADER_SCAN_ROWS}"
    if header_at.width:
        last = column_letter(column_index(header_at.first_column) + header_at.width - 1)
        return f"{quoted}!{header_at.first_column}{header_at.row}:{last}{header_at.row}"
    if header_at.first_column == "A":
        return f"{quoted}!{header_at.row}:{header_at.row}"
    return f"{quoted}!{header_at.first_column}{header_at.row}:{header_at.row}"


def _sheet_tab(
    sheet_id: int,
    rows: list[dict],
    header_only: bool = False,
    header_at: HeaderAt | None = None,
) -> SheetTab:
    """The tab's header and its count of data rows: the index after the last row holding
    any value, where ``appendCells`` appends. ``rows`` are the cells Google served for the
    asked range."""
    cells = [[cell or {} for cell in (row.get("values") or [])] for row in rows]
    grid = [[cell.get("formattedValue", "") for cell in row] for row in cells]
    date_cells = {}
    for r, row in enumerate(cells):
        for c, cell in enumerate(row):
            number_format = cell.get("effectiveFormat", {}).get("numberFormat", {})
            if number_format.get("type") == "DATE" and "numberValue" in cell.get(
                "effectiveValue", {}
            ):
                date_cells[r, c] = number_format.get("pattern", "")
    tab = sheet_tab_from_grid(sheet_id, grid, header_only, header_at, date_cells)
    landing = cells[tab.data_rows] if tab.data_rows < len(cells) else []
    row_formats = {
        c: cell["userEnteredFormat"]["numberFormat"]
        for c, cell in enumerate(landing)
        if "numberFormat" in cell.get("userEnteredFormat", {})
    }
    return replace(tab, row_formats=row_formats)


def _cell_data(value: str | float | SheetDate) -> dict:
    """One appended cell as Sheets' ``CellData``."""
    if isinstance(value, SheetDate):
        number_format = {"type": "DATE"}
        if value.pattern:
            number_format["pattern"] = value.pattern
        return {
            "userEnteredValue": {"numberValue": value.serial},
            "userEnteredFormat": {"numberFormat": number_format},
        }
    if isinstance(value, (int, float)):
        return {"userEnteredValue": {"numberValue": value}}
    return {"userEnteredValue": {"stringValue": value}}


def find_header(grid: list[list[str]]) -> tuple[int, int, list[str]] | None:
    """The header of a grid's first 20 rows: its 1-based row, the zero-based index of its
    first column and its cells from the first to the last non-empty one (a blank inside
    is kept, for the caller to refuse). None when no row has two non-empty cells."""
    for number, row in enumerate(grid[:HEADER_SCAN_ROWS], start=1):
        filled = [i for i, value in enumerate(row) if str(value).strip()]
        if len(filled) >= HEADER_MIN_CELLS:
            return number, filled[0], list(row[filled[0] : filled[-1] + 1])
    return None


def sheet_tab_from_grid(
    sheet_id: int,
    grid: list[list[str]],
    header_only: bool,
    header_at: HeaderAt | None,
    date_cells: dict[tuple[int, int], str] | None = None,
) -> SheetTab:
    """The one place both the real client and the fake turn served cells into a SheetTab.

    ``grid`` starts where the asked range starts: the tab's top-left for a scan or a whole
    tab read, the recorded span's first cell for a header-only read of a recorded place."""
    data_rows = 0
    for i, row in enumerate(grid):
        if any(value != "" for value in row):
            data_rows = i + 1
    if header_only and header_at is None:
        found = find_header(grid)
        if found is None:
            return SheetTab(sheet_id, (), data_rows)
        row_number, first, cells = found
        return SheetTab(sheet_id, tuple(cells), data_rows, row_number, column_letter(first))
    place = header_at or HeaderAt()
    first = column_index(place.first_column)
    if header_only:
        cells = grid[0] if grid else []
    else:
        cells = grid[place.row - 1][first:] if len(grid) >= place.row else []
    if place.width:
        cells = cells[: place.width]
    header = tuple(_trim_trailing_empty(cells))
    dates = {}
    if not header_only:
        for column, name in enumerate(header, start=first):
            # The column's last non-empty data cell says whether it holds dates. An ISO date
            # stored as text says nothing either way, so the cell above it decides.
            for r in range(len(grid) - 1, place.row - 1, -1):
                if column >= len(grid[r]) or grid[r][column] == "":
                    continue
                if (r, column) in (date_cells or {}):
                    dates[name] = date_cells[r, column]
                    break
                if not ISO_DATE.fullmatch(str(grid[r][column])):
                    break
    return SheetTab(sheet_id, header, data_rows, place.row, place.first_column, dates)


def _picker_item(file: dict) -> DriveItem:
    """One Drive file as a picker row: the kind the grant picker acts on, its link and
    the shared drive it sits in. Both listings (the top level and one folder) map here."""
    link = file.get("webViewLink") or f"https://drive.google.com/file/d/{file['id']}"
    mime = file.get("mimeType")
    kind = "folder" if mime == MIME_FOLDER else "sheet" if mime == MIME_SHEET else "file"
    return DriveItem(
        file["id"],
        file["name"],
        link,
        kind,
        mime_type=mime or "",
        drive_id=file.get("driveId") or "",
    )


def _is_drive_root(file: DriveFile) -> bool:
    """A shared drive's root: its ``driveId`` is its own ID."""
    return bool(file.drive_id) and file.drive_id == file.id


def _drive_file(file: dict) -> DriveFile:
    return DriveFile(
        id=file["id"],
        name=file["name"],
        mime_type=file["mimeType"],
        version=str(file.get("version", "")),
        web_view_link=file.get("webViewLink", ""),
        trashed=bool(file.get("trashed", False)),
        parents=tuple(file.get("parents") or ()),
        drive_id=file.get("driveId", ""),
        owners=tuple(_drive_person(p) for p in file.get("owners") or ()),
        last_editor=_drive_person(file["lastModifyingUser"])
        if file.get("lastModifyingUser")
        else None,
    )


def _drive_person(user: dict) -> DrivePerson:
    return DrivePerson(user.get("emailAddress") or None, bool(user.get("me")))


class FakeGoogleAccounts:
    """The same surface without Google: the accounts by ID, what is shared with each
    email, and the failure injections in one place."""

    def __init__(self, project_id: str = "test-project"):
        self.project_id = project_id
        self.accounts: dict[str, str] = {}
        self.shared: dict[str, list[DriveItem]] = {}
        self.created: list[str] = []
        self.create_calls: list[str] = []
        self.delete_calls: list[str] = []
        # The picker's reads, in order: the method and the folder or Sheet it asked for.
        self.picker_calls: list[tuple[str, str]] = []
        # The (email, refresh token) of every revoke of an agent user's sign-in (D-53).
        self.revoke_calls: list[tuple[str, str]] = []
        # The refresh tokens Google issued per user, and the ones it has ended. A revoke ends
        # every one the user has, as Google's does.
        self._issued: dict[str, set[str]] = {}
        self._ended: set[str] = set()
        self._fail_after_write = {
            "create": 0,
            "delete": 0,
            "comment": 0,
            "append": 0,
            "copy": 0,
            "fill": 0,
            "replace": 0,
            "slide": 0,
            "suggest": 0,
            "event": 0,
            "revoke": 0,
        }
        self._hang_after_write: dict[str, list[Hang]] = {
            "create": [],
            "delete": [],
            "comment": [],
            "append": [],
            "copy": [],
            "replace": [],
            "slide": [],
            "suggest": [],
            "event": [],
            "revoke": [],
        }
        self._check_error: Exception | None = None
        self._visibility_delay = 0
        self._etags = 0
        self._hidden_comments: dict[str, int] = {}
        self._hidden_metadata: dict[int, int] = {}
        self._hidden_copies: dict[str, int] = {}
        self._sheet_read_hangs: list[Hang] = []
        self._doc_read_hangs: list[Hang] = []
        self._list_error: Exception | None = None
        self._delete_error: Exception | None = None
        # The calendars shared with the account, by ID, with their events; a calendar in
        # ``calendar_errors`` answers with that error. ``calendar_calls`` records the
        # (method, email, calendar IDs) of every call.
        self.calendars: dict[str, tuple[CalendarInfo, list[CalendarEvent]]] = {}
        self.calendar_errors: dict[str, Exception] = {}
        self.calendar_access_error: Exception | None = None
        self.calendar_calls: list[tuple[str, str, tuple[str, ...]]] = []
        # What each created event was sent with, by ID, and the guests Google emailed, in order.
        self.new_events: dict[str, NewEvent] = {}
        self.guest_emails: list[tuple[str, tuple[str, ...]]] = []
        # The Drive tree the read surface serves: metadata by ID, a folder's child IDs,
        # and each exportable file's text sections. ``get_calls``, ``export_calls`` and
        # ``list_calls`` record the (email, ID) production asked with, so a test can see
        # an unchanged file was not re-exported and whose account read. The failure
        # injections live here, not monkeypatched per test.
        self.drive_files: dict[str, DriveFile] = {}
        self.drive_children: dict[str, list[str]] = {}
        self.drive_content: dict[str, list[DriveSection]] = {}
        # The text of a Doc's headers and footers, which the plain-text export leaves out:
        # the structural read returns it, a copy carries it and the fill replaces in it.
        self.drive_segments: dict[str, list[str]] = {}
        # False models a fill that does not reach headers and footers, so the post-fill
        # check has something to catch.
        self.fill_reaches_segments = True
        self.drive_refused: set[str] = set()
        # Docs the account may only view: a read for a write is refused as Google's is.
        self.viewer_only: set[str] = set()
        # How many tabs a Doc has, when more than one: file ID -> count.
        self.doc_tabs: dict[str, int] = {}
        # The comments each file carries, as Google returns them (id, content, author).
        # ``comment_calls`` and ``comment_list_calls`` record the (email, file ID) of every
        # create and list, so a test can see whose account wrote and that a lookup ran.
        self.drive_comments: dict[str, list[dict]] = {}
        self.comment_calls: list[tuple[str, str]] = []
        self.comment_list_calls: list[tuple[str, str]] = []
        # The Sheet tabs each file carries: file ID -> tab name -> its numeric sheet ID and
        # its rows (row 0 the header). ``sheet_metadata`` holds the developer metadata as
        # Google returns it; ``append_calls``, ``sheet_read_calls`` and ``metadata_search_calls``
        # record the (email, file ID) of every call, so a test sees whose account wrote and
        # that a lookup ran. The append failure injections live in ``_after_write``.
        self.sheets: dict[str, dict[str, dict]] = {}
        self.sheet_metadata: dict[str, list[dict]] = {}
        self.append_calls: list[tuple[str, str]] = []
        self.append_kept_formats: list[dict[int, dict] | None] = []
        self.sheet_read_calls: list[tuple[str, str]] = []
        self.metadata_search_calls: list[tuple[str, str]] = []
        self._next_sheet_id = 1
        self._next_metadata_id = 1
        # The create-from-template surface (D-49): each file's appProperties, and the
        # (email, ID) of every copy, appProperty search and fill, so a test sees whose account
        # wrote and that a lookup ran. A copied Doc's text lives in ``drive_content`` like any
        # Doc's; ``fill_doc`` applies the ordered literal replacements there. The copy and
        # fill failure injections live in ``_after_write``.
        self.drive_app_properties: dict[str, dict[str, str]] = {}
        self.drive_created: dict[str, datetime] = {}
        self.drive_clock: Callable[[], datetime] = lambda: datetime.now(UTC)
        self.copy_calls: list[tuple[str, str]] = []
        self.app_search_calls: list[tuple[str, str]] = []
        self.fill_calls: list[tuple[str, str]] = []
        # The section-replace surface (D-50): each Doc's structural model — its opaque
        # revisionId and its body entries (paragraphs of text and named style, a table entry
        # ``{kind: "table", size}``, an inline-image paragraph ``{image: True}``) — and the
        # (email, ID) of every documents.get and section batchUpdate, so a test sees whose
        # account read and wrote. The replace follows Google's structural rules (insert copies
        # the style at the index, the body's final newline cannot be deleted, a table's start
        # index refuses an insert). The replace failure injections live in ``_after_write``.
        self.docs: dict[str, dict] = {}
        self.doc_read_calls: list[tuple[str, str]] = []
        self.template_read_calls: list[tuple[str, str]] = []
        self.doc_replace_calls: list[tuple[str, str]] = []
        # The suggestion surface (D-54): the (email, ID) of every SUGGEST batchUpdate, and
        # whether each documents.get asked for the inline suggestions view. A pending suggestion
        # lives in its Doc's model (``docs[id]["suggestions"]``), outside ``paragraphs``, so the
        # plain text is unchanged until the owner accepts.
        self.doc_suggest_calls: list[tuple[str, str]] = []
        # Decks as a change on a slide sees them: the revision, and each slide's texts by
        # element ID. ``deck_write_calls`` are the (email, ID) of every request to change one.
        self.decks: dict[str, dict] = {}
        self.deck_write_calls: list[tuple[str, str]] = []
        self._before_deck_write: list[Callable[[], None]] = []
        # The forms shared with the account and what was answered; ``form_calls`` are the
        # (email, ID) of every read of either.
        self.forms: dict[str, tuple[GoogleForm, list[FormAnswer]]] = {}
        self.form_errors: dict[str, Exception] = {}
        self.form_calls: list[tuple[str, str]] = []
        self.export_calls: list[tuple[str, str]] = []
        self.get_calls: list[tuple[str, str]] = []
        self.list_calls: list[tuple[str, str]] = []
        self._export_error: Exception | None = None
        self._get_error: Exception | None = None
        self._children_error: Exception | None = None
        # A file whose export always fails (a lasting refusal), for the retry-then-count path.
        self.drive_export_errors: dict[str, Exception] = {}
        # A folder whose listing always fails (a lasting refusal), for the incomplete-walk path.
        self.drive_children_errors: dict[str, Exception] = {}
        # A file whose get always fails (a lasting refusal), for the unreadable-root path.
        self.drive_get_errors: dict[str, Exception] = {}

    def fail_after_write(self, kind: str = "create", times: int = 1) -> None:
        """The next ``times`` writes of ``kind`` ("create", "delete", "comment", "append",
        "copy", "fill", "replace", "slide", "suggest", "event" or "revoke") take effect and then
        raise, as when the response is lost."""
        self._fail_after_write[kind] = times

    def hang_after_write(self, kind: str = "create") -> Hang:
        """The next write of ``kind`` ("create", "delete", "comment", "append", "copy",
        "replace", "slide", "suggest", "event" or "revoke") takes effect, then waits until the
        returned ``Hang`` is released. Another attempt meanwhile runs normally: this is how two overlap."""
        hang = Hang()
        self._hang_after_write[kind].append(hang)
        return hang

    def delay_visibility(self, calls: int) -> None:
        """A comment, appended row or copied Doc created from now on is left out of the next
        ``calls`` comment lists, metadata searches or appProperty searches, as when Google's
        search lags a write."""
        self._visibility_delay = calls

    def hang_next_sheet_read(self) -> Hang:
        """The next ``read_sheet`` waits until the returned ``Hang`` is released, as a slow
        Sheets read does. Other reads run normally."""
        hang = Hang()
        self._sheet_read_hangs.append(hang)
        return hang

    def hang_next_doc_read(self) -> Hang:
        """The next ``read_doc`` waits until the returned ``Hang`` is released, as a slow Docs
        read does. Other reads run normally."""
        hang = Hang()
        self._doc_read_hangs.append(hang)
        return hang

    @staticmethod
    def _tick(hidden: dict[str | int, int]) -> None:
        for key in list(hidden):
            hidden[key] -= 1
            if hidden[key] <= 0:
                del hidden[key]

    def fail_next_list(self, error: Exception) -> None:
        """Make the next list_shared raise ``error``."""
        self._list_error = error

    def fail_next_delete(self, error: Exception) -> None:
        """Make the next delete_account raise ``error`` before it changes anything."""
        self._delete_error = error

    def account_email(self, account_id: str) -> str:
        return f"{account_id}@{self.project_id}.iam.gserviceaccount.com"

    async def ensure_account(self, account_id: str) -> str:
        self.create_calls.append(account_id)
        if account_id in self.accounts:
            return self.accounts[account_id]
        email = self.account_email(account_id)
        self.accounts[account_id] = email
        self.created.append(account_id)
        await self._after_write("create")
        return email

    async def delete_account(self, email: str) -> bool:
        self.delete_calls.append(email)
        if self._delete_error is not None:
            error, self._delete_error = self._delete_error, None
            raise error
        account_id = next((aid for aid, e in self.accounts.items() if e == email), None)
        if account_id is None:
            return False
        del self.accounts[account_id]
        await self._after_write("delete")
        return True

    def issue_sign_in(self, email: str, refresh_token: str) -> None:
        """Google issued this refresh token to the user."""
        self._issued.setdefault(email.lower(), set()).add(refresh_token)

    def sign_in_works(self, refresh_token: str) -> bool:
        return refresh_token not in self._ended

    def fail_next_check(self, error: Exception) -> None:
        """Make the next check_sign_in raise ``error``."""
        self._check_error = error

    async def check_sign_in(self, connector: str, email: str, refresh_token: str) -> None:
        if self._check_error is not None:
            error, self._check_error = self._check_error, None
            raise error
        self.issue_sign_in(email, refresh_token)
        if not self.sign_in_works(refresh_token):
            raise GoogleError("reconnect_needed", status=401)

    async def revoke_user(self, email: str, refresh_token: str) -> None:
        self.revoke_calls.append((email, refresh_token))
        self._ended |= self._issued.pop(email.lower(), set()) | {refresh_token}
        await self._after_write("revoke")

    async def _after_write(self, kind: str) -> None:
        hangs = self._hang_after_write.get(kind)
        if hangs:
            await hangs.pop(0).wait()
        if self._fail_after_write[kind]:
            self._fail_after_write[kind] -= 1
            raise GoogleError("unavailable")

    async def list_shared(self, email: str) -> DriveListing:
        self.picker_calls.append(("list_shared", ""))
        if self._list_error is not None:
            error, self._list_error = self._list_error, None
            raise error
        shared = self.shared.get(email, [])
        return DriveListing(list(shared[:LIST_CAP]), len(shared) > LIST_CAP)

    # --- calendars ---------------------------------------------------------------------

    def add_calendar(
        self,
        calendar_id: str,
        name: str,
        time_zone: str = "Europe/Berlin",
        role: str = "reader",
        events: list[CalendarEvent] | None = None,
    ) -> None:
        """Share a calendar with the account."""
        info = CalendarInfo(calendar_id, name, time_zone, role)
        self.calendars[calendar_id] = (info, list(events or []))

    def _shared_calendar(
        self, method: str, email: str, *calendar_ids: str
    ) -> list[tuple[CalendarInfo, list[CalendarEvent]]]:
        self.calendar_calls.append((method, email, calendar_ids))
        for calendar_id in calendar_ids:
            if calendar_id in self.calendar_errors:
                raise self.calendar_errors[calendar_id]
            if calendar_id not in self.calendars:
                raise CalendarError("not_found", status=404)
        return [self.calendars[calendar_id] for calendar_id in calendar_ids]

    async def read_calendar(self, email: str, calendar_id: str) -> CalendarInfo:
        return self._shared_calendar("read_calendar", email, calendar_id)[0][0]

    @staticmethod
    def _within(
        events: list[CalendarEvent], start: datetime, end: datetime
    ) -> list[tuple[CalendarEvent, Busy]]:
        def moment(at) -> datetime:
            if isinstance(at, datetime):
                return at
            return datetime(at.year, at.month, at.day, tzinfo=start.tzinfo)

        there = [e for e in events if isinstance(e, CalendarEvent)]
        spans = [(e, Busy(moment(e.start), moment(e.end))) for e in there]
        return [(e, s) for e, s in spans if s.start < end and s.end > start]

    async def list_events(
        self, email: str, calendar_id: str, start: datetime, end: datetime, limit: int
    ) -> EventPage:
        info, events = self._shared_calendar("list_events", email, calendar_id)[0]
        found = [e for e, _ in self._within(events, start, end)]
        return EventPage(found[:limit], len(found) > limit, info.time_zone)

    async def busy_times(
        self, email: str, calendar_ids: list[str], start: datetime, end: datetime
    ) -> list[Busy]:
        shared = self._shared_calendar("busy_times", email, *calendar_ids)
        return [span for _, events in shared for _, span in self._within(events, start, end)]

    # An event is changed like at Google: an ID is used once for good, every change gives a new
    # ``etag``, and a move names the one it was approved on.

    def change_event(self, calendar_id: str, event_id: str, **changes: Any) -> None:
        """Somebody changed the event in Google Calendar."""
        self._put_event(calendar_id, replace(self.event(calendar_id, event_id), **changes))

    def delete_event(self, calendar_id: str, event_id: str) -> None:
        """Somebody deleted the event in Google Calendar. Google keeps the ID and the key."""
        found = self.event(calendar_id, event_id)
        self._put_event(calendar_id, DeletedEvent(event_id, found.task_key))

    def event(self, calendar_id: str, event_id: str) -> CalendarEvent | DeletedEvent | None:
        return next((e for e in self.calendars[calendar_id][1] if e.id == event_id), None)

    def _put_event(
        self, calendar_id: str, event: CalendarEvent | DeletedEvent
    ) -> CalendarEvent | DeletedEvent:
        events = self.calendars[calendar_id][1]
        if isinstance(event, CalendarEvent):
            self._etags += 1
            event = replace(event, etag=f'"{self._etags}"')
        events[:] = [e for e in events if e.id != event.id] + [event]
        return event

    def _writable(self, method: str, email: str, calendar_id: str) -> CalendarInfo:
        info, _ = self._shared_calendar(method, email, calendar_id)[0]
        if info.role not in ("writer", "owner"):
            raise CalendarError("permission_denied", status=403, reason="requiredAccessLevel")
        return info

    async def _written(self, event: CalendarEvent, guests: tuple[str, ...]) -> CalendarEvent:
        if guests:
            self.guest_emails.append((event.id, guests))
        try:
            await self._after_write("event")
        except GoogleError as err:
            raise CalendarError(err.code) from err
        return event

    async def get_event(
        self, email: str, calendar_id: str, event_id: str
    ) -> CalendarEvent | DeletedEvent | None:
        self._shared_calendar("get_event", email, calendar_id)
        return self.event(calendar_id, event_id)

    async def insert_event(self, email: str, calendar_id: str, event: NewEvent) -> CalendarEvent:
        info = self._writable("insert_event", email, calendar_id)
        if event.guests and email.endswith(SERVICE_ACCOUNT_SUFFIX):
            raise CalendarError(
                "permission_denied", status=403, reason="forbiddenForServiceAccounts"
            )
        if self.event(calendar_id, event.id) is not None:
            raise CalendarError("unavailable", status=409)
        self.new_events[event.id] = event
        url = f"https://www.google.com/calendar/event?eid={event.id[:12]}"
        made = CalendarEvent(
            event.id,
            event.title,
            event.start,
            event.end,
            info.time_zone,
            url,
            event.guests,
            task_key=event.key,
        )
        return await self._written(self._put_event(calendar_id, made), event.guests)

    async def move_event(
        self,
        email: str,
        calendar_id: str,
        event_id: str,
        etag: str,
        start: datetime,
        end: datetime,
        zone: str,
        key: str,
        *,
        notify: bool,
    ) -> CalendarEvent | DeletedEvent:
        self._writable("move_event", email, calendar_id)
        found = self.event(calendar_id, event_id)
        if found is None:
            raise CalendarError("not_found", status=404)
        if isinstance(found, DeletedEvent) or found.etag != etag:
            raise CalendarError("unavailable", status=412)
        moved = replace(found, start=start, end=end, task_key=key)
        return await self._written(
            self._put_event(calendar_id, moved), found.guests if notify else ()
        )

    async def check_calendar_access(self, email: str) -> None:
        self.calendar_calls.append(("check_calendar_access", email, ()))
        if self.calendar_access_error is not None:
            raise self.calendar_access_error

    # --- the Drive tree, for the read surface -----------------------------------------

    def add_drive_folder(
        self, folder_id: str, name: str, parent: str | None = None, drive_id: str = ""
    ) -> None:
        # A node under a shared-drive root inherits its driveId, as Google reports it.
        if not drive_id and parent is not None and parent in self.drive_files:
            drive_id = self.drive_files[parent].drive_id
        self.drive_files[folder_id] = DriveFile(
            folder_id,
            name,
            MIME_FOLDER,
            web_view_link=f"https://drive.google.com/drive/folders/{folder_id}",
            parents=(parent,) if parent is not None else (),
            drive_id=drive_id,
        )
        self.drive_created[folder_id] = self.drive_clock()
        self.drive_children.setdefault(folder_id, [])
        if parent is not None:
            self.drive_children.setdefault(parent, []).append(folder_id)

    def add_drive_file(
        self,
        file_id: str,
        name: str,
        mime_type: str,
        parent: str,
        sections: list[DriveSection],
        version: str = "1",
        drive_id: str = "",
    ) -> None:
        if not drive_id and parent in self.drive_files:
            drive_id = self.drive_files[parent].drive_id
        self.drive_files[file_id] = DriveFile(
            file_id,
            name,
            mime_type,
            version=version,
            web_view_link=f"https://drive.google.com/file/d/{file_id}",
            parents=(parent,),
            drive_id=drive_id,
        )
        self.drive_created[file_id] = self.drive_clock()
        self.drive_content[file_id] = list(sections)
        self.drive_children.setdefault(parent, []).append(file_id)

    def set_drive_people(
        self, file_id: str, owners: list[DrivePerson], last_editor: DrivePerson | None
    ) -> None:
        self.drive_files[file_id] = replace(
            self.drive_files[file_id], owners=tuple(owners), last_editor=last_editor
        )

    def set_drive_version(self, file_id: str, version: str) -> None:
        self.drive_files[file_id] = replace(self.drive_files[file_id], version=version)

    def set_drive_content(self, file_id: str, sections: list[DriveSection]) -> None:
        self.drive_content[file_id] = list(sections)

    def set_drive_segments(self, file_id: str, texts: list[str]) -> None:
        """A Doc's header and footer texts, as ``documents.get`` returns them."""
        self.drive_segments[file_id] = list(texts)

    def trash_drive_file(self, file_id: str) -> None:
        self.drive_files[file_id] = replace(self.drive_files[file_id], trashed=True)

    def remove_drive_child(self, parent: str, child_id: str) -> None:
        self.drive_children[parent] = [c for c in self.drive_children[parent] if c != child_id]
        child = self.drive_files.get(child_id)
        if child is not None:
            self.drive_files[child_id] = replace(
                child, parents=tuple(p for p in child.parents if p != parent)
            )

    def move_drive_child(self, from_parent: str, to_parent: str, child_id: str) -> None:
        """Move a child to another folder: sharing follows the file, its parents change,
        and its driveId becomes the new folder's, as Google reports it (empty in My Drive)."""
        self.remove_drive_child(from_parent, child_id)
        self.drive_children.setdefault(to_parent, []).append(child_id)
        child = self.drive_files[child_id]
        parent = self.drive_files.get(to_parent)
        self.drive_files[child_id] = replace(
            child, parents=(*child.parents, to_parent), drive_id=parent.drive_id if parent else ""
        )

    def add_drive_comment(self, file_id: str, content: str, mine: bool = True) -> str:
        """A comment already on a file, as Google would return it; its ID comes back.
        ``mine=False`` is another author's comment (the marker lookup must not count it)."""
        comment = {"id": str(uuid.uuid4()), "content": content, "author": {"me": mine}}
        self.drive_comments.setdefault(file_id, []).append(comment)
        return comment["id"]

    def add_sheet_tab(self, file_id: str, tab: str, header: list[str], rows=()) -> int:
        """A tab of a Sheet as Google would serve it: its header row and any data rows.
        Returns the tab's numeric sheet ID. The file itself is added with add_drive_file."""
        sheet_id = self._next_sheet_id
        self._next_sheet_id += 1
        self.sheets.setdefault(file_id, {})[tab] = {
            "sheet_id": sheet_id,
            "rows": [list(header), *[list(r) for r in rows]],
        }
        return sheet_id

    def set_sheet_rows(self, file_id: str, tab: str, rows: list[list[str]]) -> None:
        """Replace a tab's whole grid, so a header can sit below a title or right of column A."""
        self.sheets[file_id][tab]["rows"] = [list(r) for r in rows]

    def set_sheet_header(self, file_id: str, tab: str, header: list[str]) -> None:
        """Replace a tab's header row, as a creator editing the Sheet's columns would."""
        self.sheets[file_id][tab]["rows"][0] = list(header)

    def add_drive_doc(
        self,
        file_id: str,
        name: str,
        paragraphs: list[dict],
        parent: str,
        revision_id: str = "1",
        drive_id: str = "",
    ) -> None:
        """A Google Doc as the section write reads it: a Drive file (indexed like any Doc)
        plus its structural model — a revisionId and body entries: paragraphs of
        ``{text, style}`` (each text ending in a newline), a table ``{kind: "table", size}``
        occupying ``size`` index units, or an inline-image paragraph ``{image: True}``. The
        export text is the paragraphs joined (a table contributes no text)."""
        text = "".join(p["text"] for p in paragraphs if p.get("kind") != "table")
        self.add_drive_file(
            file_id,
            name,
            MIME_DOC,
            parent,
            [DriveSection("", text)],
            version=revision_id,
            drive_id=drive_id,
        )
        self.docs[file_id] = {
            "revision_id": revision_id,
            "paragraphs": [dict(p) for p in paragraphs],
        }

    def add_drive_deck(
        self, file_id: str, name: str, slides: list[dict[str, str]], parent: str
    ) -> None:
        """A Google Slides deck: for each slide, its texts by element ID."""
        text = "\n".join(t for slide in slides for t in slide.values())
        self.add_drive_file(file_id, name, MIME_SLIDES, parent, [DriveSection("", text)])
        self.decks[file_id] = {
            "revision_id": uuid.uuid4().hex,
            "slides": [dict(slide) for slide in slides],
        }

    def edit_slide(self, file_id: str, slide: int, element_id: str, text: str) -> None:
        """Somebody changes one text of the deck. ``slide`` counts from 1."""
        self.decks[file_id]["slides"][slide - 1][element_id] = text
        self.decks[file_id]["revision_id"] = uuid.uuid4().hex

    def before_deck_write(self, change: Callable[[], None]) -> None:
        """Run ``change`` just before the next request to change a deck reaches Google, as when
        somebody edits between our read and our write."""
        self._before_deck_write.append(change)

    def slide_texts(self, file_id: str) -> list[dict[str, str]]:
        return [dict(slide) for slide in self.decks[file_id]["slides"]]

    def add_form(self, form: GoogleForm, answers: list[FormAnswer] | None = None) -> None:
        self.forms[form.id] = (form, list(answers or []))

    def set_doc_revision(self, file_id: str, revision_id: str) -> None:
        """Move a Doc to another revision, as a collaborator's edit would (the write's
        requiredRevisionId no longer holds)."""
        self.docs[file_id]["revision_id"] = revision_id
        self.set_drive_version(file_id, revision_id)

    def fail_next_export(self, error: Exception) -> None:
        self._export_error = error

    def fail_export_for(self, file_id: str, error: Exception) -> None:
        """Make every export of ``file_id`` raise ``error`` (a lasting refusal)."""
        self.drive_export_errors[file_id] = error

    def fail_children_for(self, folder_id: str, error: Exception) -> None:
        """Make every listing of ``folder_id`` raise ``error`` (a lasting refusal)."""
        self.drive_children_errors[folder_id] = error

    def fail_get_for(self, file_id: str, error: Exception) -> None:
        """Make every get of ``file_id`` raise ``error`` (a lasting refusal)."""
        self.drive_get_errors[file_id] = error

    def fail_next_get(self, error: Exception) -> None:
        self._get_error = error

    def fail_next_children(self, error: Exception) -> None:
        self._children_error = error

    async def list_children(self, email: str, folder_id: str) -> list[DriveFile]:
        self.list_calls.append((email, folder_id))
        if self._children_error is not None:
            error, self._children_error = self._children_error, None
            raise error
        if folder_id in self.drive_children_errors:
            raise self.drive_children_errors[folder_id]
        folder = self.drive_files.get(folder_id)
        if folder is None or folder.trashed:
            raise GoogleError("not_found", status=404)
        if folder_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        return [
            replace(self.drive_files[c], owners=(), last_editor=None)
            for c in self.drive_children.get(folder_id, [])
            if c in self.drive_files and not self.drive_files[c].trashed
        ]

    async def list_folder_files(self, email: str, folder_id: str) -> list[FolderFile]:
        try:
            children = await self.list_children(email, folder_id)
        except GoogleError as err:
            if err.status != 404:
                raise
            return []
        return [
            FolderFile(
                f.id,
                f.mime_type,
                self.drive_created[f.id],
                frozenset(self.drive_app_properties.get(f.id, {})),
            )
            for f in children
        ]

    async def list_folder(self, email: str, folder_id: str) -> DriveListing:
        # The same two paths as the real client: a shared drive's root through
        # ``get_drive``, a folder through ``get_file``; either refuses an ID the account
        # cannot see.
        try:
            await self.get_drive(email, folder_id)
        except GoogleError as err:
            if err.status != 404:
                raise
            await self.get_file(email, folder_id)
        children = await self.list_children(email, folder_id)
        children.sort(key=lambda f: (f.mime_type != MIME_FOLDER, f.name))
        items = [
            DriveItem(
                f.id,
                f.name,
                f.web_view_link,
                "folder"
                if f.mime_type == MIME_FOLDER
                else "sheet"
                if f.mime_type == MIME_SHEET
                else "file",
                mime_type=f.mime_type,
                drive_id=f.drive_id,
            )
            for f in children
        ]
        return DriveListing(items[:LIST_CAP], len(items) > LIST_CAP)

    async def get_file(self, email: str, file_id: str) -> DriveFile:
        self.get_calls.append((email, file_id))
        if self._get_error is not None:
            error, self._get_error = self._get_error, None
            raise error
        if file_id in self.drive_get_errors:
            raise self.drive_get_errors[file_id]
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        file = self.drive_files.get(file_id)
        # Google answers ``files.get`` for a shared drive's ID with a 404: a drive is not a
        # file; ``drives.get`` is how it is read.
        if file is None or _is_drive_root(file):
            raise GoogleError("not_found", status=404)
        return file

    async def export_file(self, email: str, file_id: str, mime_type: str) -> list[DriveSection]:
        self.export_calls.append((email, file_id))
        if self._export_error is not None:
            error, self._export_error = self._export_error, None
            raise error
        if file_id in self.drive_export_errors:
            raise self.drive_export_errors[file_id]
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        return list(self.drive_content.get(file_id, []))

    async def get_drive(self, email: str, drive_id: str) -> DriveFile:
        self.get_calls.append((email, drive_id))
        if drive_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        drive = self.drive_files.get(drive_id)
        if drive is None or not _is_drive_root(drive):
            raise GoogleError("not_found", status=404)
        return DriveFile(
            drive.id,
            drive.name,
            MIME_FOLDER,
            web_view_link=f"https://drive.google.com/drive/folders/{drive.id}",
        )

    async def list_drive_children(self, email: str, drive_id: str) -> list[DriveFile]:
        return await self.list_children(email, drive_id)

    async def list_comments(self, email: str, file_id: str) -> list[DriveComment]:
        self.comment_list_calls.append((email, file_id))
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        found = [
            DriveComment(c["id"], c["content"], bool((c.get("author") or {}).get("me", False)))
            for c in self.drive_comments.get(file_id, [])
            if c["id"] not in self._hidden_comments
        ]
        self._tick(self._hidden_comments)
        return found

    async def create_comment(self, email: str, file_id: str, content: str) -> str:
        self.comment_calls.append((email, file_id))
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        comment_id = self.add_drive_comment(file_id, content)
        if self._visibility_delay:
            self._hidden_comments[comment_id] = self._visibility_delay
        await self._after_write("comment")
        return comment_id

    async def read_sheet(
        self,
        email: str,
        file_id: str,
        tab: str,
        header_only: bool = False,
        header_at: HeaderAt | None = None,
    ) -> SheetTab:
        self.sheet_read_calls.append((email, file_id))
        if self._sheet_read_hangs:
            await self._sheet_read_hangs.pop(0).wait()
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        state = self.sheets.get(file_id, {}).get(tab)
        if state is None:
            raise GoogleError("refused", f"The Sheet has no tab named '{tab}'.", status=400)
        # Google answers a ranges read with the asked cells alone: the first 20 rows for a
        # scan, the recorded row's span from its first cell for a check of a recorded place.
        grid = state["rows"]
        if header_only and header_at is None:
            grid = grid[:HEADER_SCAN_ROWS]
        elif header_only:
            first = column_index(header_at.first_column)
            row = grid[header_at.row - 1] if len(grid) >= header_at.row else []
            grid = [row[first:]]
        date_cells = {
            (r, c): cell.pattern
            for r, row in enumerate(grid)
            for c, cell in enumerate(row)
            if isinstance(cell, SheetDate)
        }
        # Served as Google serves them: every cell's formatted text.
        grid = [
            [str(cell.serial) if isinstance(cell, SheetDate) else cell for cell in r] for r in grid
        ]
        return sheet_tab_from_grid(state["sheet_id"], grid, header_only, header_at, date_cells)

    async def list_sheet_tabs(self, email: str, file_id: str) -> list[str]:
        self.picker_calls.append(("list_sheet_tabs", file_id))
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        return list(self.sheets.get(file_id, {}))

    async def search_sheet_metadata(
        self, email: str, file_id: str, key: str, value: str
    ) -> list[SheetMetadata]:
        self.metadata_search_calls.append((email, file_id))
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        found = [
            SheetMetadata(
                m["metadataId"],
                m["metadataKey"],
                m["metadataValue"],
                m["location"]["dimensionRange"]["startIndex"],
            )
            for m in self.sheet_metadata.get(file_id, [])
            if m["metadataId"] not in self._hidden_metadata
            and m["metadataKey"] == key
            and m["metadataValue"] == value
        ]
        self._tick(self._hidden_metadata)
        return found

    async def append_sheet_row(
        self,
        email: str,
        file_id: str,
        sheet_id: int,
        row: list[str | int | float | SheetDate],
        row_index: int,
        key: str,
        value: str,
        first_column: str = "A",
        keep_formats: dict[int, dict] | None = None,
    ) -> str:
        self.append_calls.append((email, file_id))
        self.append_kept_formats.append(keep_formats)
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        tab = next(
            (t for t, s in self.sheets.get(file_id, {}).items() if s["sheet_id"] == sheet_id),
            None,
        )
        if tab is None:
            raise GoogleError("refused", "The Sheet has no tab with that ID.", status=400)
        rows = self.sheets[file_id][tab]["rows"]
        row = [""] * column_index(first_column) + list(row)
        # appendCells adds after the last row with data, inserting rows if necessary — it
        # never overwrites a data row, whatever index the read before the write computed.
        end = 0
        for i, existing in enumerate(rows):
            if any(value != "" for value in existing):
                end = i + 1
        while len(rows) < end:
            rows.append([])
        if len(rows) == end:
            rows.append(list(row))
        else:
            rows[end] = list(row)
        metadata_id = self._next_metadata_id
        self._next_metadata_id += 1
        self.sheet_metadata.setdefault(file_id, []).append(
            {
                "metadataId": metadata_id,
                "metadataKey": key,
                "metadataValue": value,
                "location": {
                    "dimensionRange": {
                        "sheetId": sheet_id,
                        "dimension": "ROWS",
                        "startIndex": row_index,
                        "endIndex": row_index + 1,
                    }
                },
            }
        )
        if self._visibility_delay:
            self._hidden_metadata[metadata_id] = self._visibility_delay
        await self._after_write("append")
        return str(metadata_id)

    async def copy_file(
        self, email: str, template_id: str, folder_id: str, title: str, key: str, value: str
    ) -> DriveFile:
        self.copy_calls.append((email, template_id))
        if template_id in self.drive_refused or folder_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if template_id not in self.drive_files or folder_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        folder = self.drive_files[folder_id]
        # The pilot's service account cannot own files: a copy into My Drive is refused,
        # as Google refuses it for an account that can only write inside shared drives.
        if not folder.drive_id:
            raise GoogleError(
                "invalid_destination",
                "New Docs can only be created in a shared drive folder",
                status=400,
            )
        new_id = f"new-doc-{uuid.uuid4().hex}"
        copied = DriveFile(
            new_id,
            title,
            self.drive_files[template_id].mime_type,
            version="1",
            web_view_link=f"https://drive.google.com/file/d/{new_id}",
            parents=(folder_id,),
            drive_id=folder.drive_id,
        )
        self.drive_files[new_id] = copied
        self.drive_created[new_id] = self.drive_clock()
        self.drive_content[new_id] = list(self.drive_content.get(template_id, []))
        self.drive_segments[new_id] = list(self.drive_segments.get(template_id, []))
        self.drive_children.setdefault(folder_id, []).append(new_id)
        # The marker lands with the copy, as the one files.copy request carries it.
        self.drive_app_properties.setdefault(new_id, {})[key] = value
        if self._visibility_delay:
            self._hidden_copies[new_id] = self._visibility_delay
        await self._after_write("copy")
        return copied

    async def search_app_properties(
        self, email: str, folder_id: str, drive_id: str, key: str, value: str
    ) -> list[DriveFile]:
        self.app_search_calls.append((email, folder_id))
        if folder_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if folder_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        found = [
            self.drive_files[c]
            for c in self.drive_children.get(folder_id, [])
            if c in self.drive_files
            and not self.drive_files[c].trashed
            and c not in self._hidden_copies
            and self.drive_app_properties.get(c, {}).get(key) == value
        ]
        self._tick(self._hidden_copies)
        return found

    def _check_text_file(self, file_id: str, file_type: str) -> None:
        """Docs and Slides each refuse the other's files."""
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        if (self.drive_files[file_id].mime_type == MIME_SLIDES) != (file_type == SLIDES):
            raise GoogleError("refused", status=400)

    async def fill_doc(
        self,
        email: str,
        file_id: str,
        replacements: list[tuple[str, str]],
        file_type: str = "",
    ) -> None:
        self.fill_calls.append((email, file_id))
        self._check_text_file(file_id, file_type)
        filled = []
        for section in self.drive_content.get(file_id, []):
            text = section.text
            for old, new in replacements:
                text = text.replace(old, new)
            filled.append(DriveSection(section.heading, text))
        self.drive_content[file_id] = filled
        segments = []
        for text in self.drive_segments.get(file_id, []):
            for old, new in replacements if self.fill_reaches_segments else []:
                text = text.replace(old, new)
            segments.append(text)
        self.drive_segments[file_id] = segments
        await self._after_write("fill")

    async def read_template_text(self, email: str, file_id: str, file_type: str = "") -> str:
        self.template_read_calls.append((email, file_id))
        self._check_text_file(file_id, file_type)
        body = [s.text for s in self.drive_content.get(file_id, [])]
        return "\n".join(body + self.drive_segments.get(file_id, []))

    async def read_doc(
        self, email: str, file_id: str, *, suggestions: bool = False, count_tabs: bool = False
    ) -> DocRead:
        self.doc_read_calls.append((email, file_id))
        if self._doc_read_hangs:
            await self._doc_read_hangs.pop(0).wait()
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        if file_id in self.viewer_only:
            raise view_only_error(email, suggestions=suggestions)
        doc = self.docs.get(file_id)
        if doc is None:
            # A Doc added without a structural model: its export text as normal paragraphs.
            text = "\n".join(s.text for s in self.drive_content.get(file_id, []))
            paragraphs = _split_doc_paragraphs(text + "\n")
            revision_id = self.drive_files[file_id].version or "1"
        else:
            paragraphs = doc["paragraphs"]
            revision_id = doc["revision_id"]
        bounds, _, foreign, _ = _fake_doc_index(paragraphs)
        indexed: list[DocParagraph] = []
        tables: list[DocTable] = []
        for p, (s, e) in zip(paragraphs, bounds):
            if p.get("kind") != "table":
                indexed.append(
                    DocParagraph(
                        p["text"],
                        p.get("style", "NORMAL_TEXT"),
                        s,
                        e,
                        bold=bool(p.get("bold")) and bool(p["text"].strip()),
                        underline=bool(p.get("underline")) and bool(p["text"].strip()),
                        rule=bool(p.get("rule")),
                    )
                )
            elif "rows" in p:
                cells = _fake_table_cells(p, s)
                tables.append(
                    DocTable(
                        s,
                        e,
                        tuple(
                            tuple(
                                DocCell(
                                    text,
                                    ts,
                                    te,
                                    plain=(r, c) not in p.get("image_cells", ()),
                                    why="an image" if (r, c) in p.get("image_cells", ()) else "",
                                )
                                for c, (text, (ts, te)) in enumerate(zip(row, row_cells))
                            )
                            for r, (row, row_cells) in enumerate(zip(p["rows"], cells))
                        ),
                    )
                )
        # Every read asks for the inline view, so a pending suggestion is listed as that view
        # lists it: its text at the index it has in the Doc without suggestions.
        suggestions_pending = (doc or {}).get("suggestions", [])
        return DocRead(
            revision_id,
            self.drive_files[file_id].name,
            tuple(indexed),
            tuple(foreign),
            tuple(tables),
            tuple(t for sg in suggestions_pending for t in sg["insertions"]),
            tuple(t for sg in suggestions_pending for t in sg["deletions"]),
            _fake_segments(paragraphs),
            tabs=self.doc_tabs.get(file_id, 1) if count_tabs else 1,
        )

    async def replace_doc_section(
        self, email: str, file_id: str, required_revision_id: str, edits: list[DocEdit]
    ) -> str:
        self.doc_replace_calls.append((email, file_id))
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        doc = self.docs.get(file_id)
        if doc is None:
            raise GoogleError("refused", "The Doc has no readable body.", status=400)
        # The revision is the lock: a Doc that moved since the read refuses, nothing written.
        if required_revision_id != doc["revision_id"]:
            raise GoogleError(
                "revision_mismatch",
                "The document changed since this write was drafted.",
                status=400,
            )
        edits = _fake_from_inline(edits, doc)
        # Google's structural rules, in request order: insert first (the new paragraphs take
        # the style at the insertion index), then delete the shifted old range (never the
        # body's final newline), then normalise an empty part's inserted range to
        # NORMAL_TEXT and clear its bullets. A table's start index refuses an insert. A refused
        # request leaves the Doc as it was.
        result = _fake_apply_edits(doc["paragraphs"], edits)
        doc["paragraphs"] = result
        # The revision is opaque, as Google's revisionId is: a write moves it to a fresh token,
        # never a number a caller could predict or compare arithmetically.
        doc["revision_id"] = uuid.uuid4().hex
        self.set_drive_version(file_id, doc["revision_id"])
        self.drive_content[file_id] = [
            DriveSection("", "".join(p["text"] for p in result if p.get("kind") != "table"))
        ]
        await self._after_write("replace")
        return file_id

    async def suggest_doc_section(
        self, email: str, file_id: str, required_revision_id: str, edits: list[DocEdit]
    ) -> tuple[str, ...]:
        self.doc_suggest_calls.append((email, file_id))
        if file_id in self.drive_refused:
            raise GoogleError("permission_denied", DRIVE_REFUSED_TEXT, status=403)
        if file_id not in self.drive_files:
            raise GoogleError("not_found", status=404)
        doc = self.docs.get(file_id)
        if doc is None:
            raise GoogleError("refused", "The Doc has no readable body.", status=400)
        if required_revision_id != doc["revision_id"]:
            raise GoogleError(
                "revision_mismatch",
                "The document changed since this write was drafted.",
                status=400,
            )
        edits = _fake_from_inline(edits, doc)
        # The batch must be one Google would accept, so the edits run on a copy exactly as a
        # replace runs them; the Doc's own paragraphs are never changed (the owner accepts or
        # rejects), and a refused request leaves the Doc as it was.
        _fake_apply_edits(doc["paragraphs"], edits)
        suggestion_id = f"suggest.{uuid.uuid4().hex[:12]}"
        # What the inline view shows of this suggestion: the text it inserts at its index and
        # the text it deletes, each at the index it has in the Doc without suggestions.
        doc.setdefault("suggestions", []).append(
            _fake_suggestion(suggestion_id, edits, doc["paragraphs"])
        )
        # A suggestion moves the revision, as a direct write does.
        doc["revision_id"] = uuid.uuid4().hex
        self.set_drive_version(file_id, doc["revision_id"])
        await self._after_write("suggest")
        return (suggestion_id,)

    async def read_deck(self, email: str, file_id: str) -> DeckRead:
        self._check_text_file(file_id, SLIDES)
        if file_id in self.viewer_only:
            raise view_only_deck_error(email)
        deck = self.decks[file_id]
        return DeckRead(
            deck["revision_id"],
            tuple(
                Slide(f"slide-{n}", tuple(SlideElement(i, t) for i, t in texts.items()))
                for n, texts in enumerate(deck["slides"], 1)
            ),
        )

    async def replace_slide_text(
        self, email: str, file_id: str, revision_id: str, slide_id: str, old: str, new: str
    ) -> int:
        self.deck_write_calls.append((email, file_id))
        if self._before_deck_write:
            self._before_deck_write.pop(0)()
        self._check_text_file(file_id, SLIDES)
        deck = self.decks[file_id]
        if revision_id != deck["revision_id"]:
            raise GoogleError("refused", status=400)
        texts = deck["slides"][int(slide_id.removeprefix("slide-")) - 1]
        changed = sum(text.count(old) for text in texts.values())
        texts.update({element_id: text.replace(old, new) for element_id, text in texts.items()})
        deck["revision_id"] = uuid.uuid4().hex
        await self._after_write("slide")
        return changed

    def _form(self, email: str, form_id: str) -> tuple[GoogleForm, list[FormAnswer]]:
        self.form_calls.append((email, form_id))
        if form_id in self.form_errors:
            raise self.form_errors[form_id]
        if form_id not in self.forms:
            raise GoogleError("not_found", status=404)
        return self.forms[form_id]

    async def read_form(self, email: str, form_id: str) -> GoogleForm:
        return self._form(email, form_id)[0]

    async def list_form_answers(
        self, email: str, form_id: str, since: datetime | None, most: int
    ) -> tuple[list[FormAnswer], bool]:
        found = [a for a in self._form(email, form_id)[1] if since is None or a.sent_at >= since]
        return found[:most], len(found) <= most

    async def list_answer_times(
        self, email: str, form_id: str, since: datetime
    ) -> dict[str, datetime]:
        return {a.id: a.sent_at for a in self._form(email, form_id)[1] if a.sent_at >= since}

    async def read_form_answer(self, email: str, form_id: str, answer_id: str) -> FormAnswer:
        for answer in self._form(email, form_id)[1]:
            if answer.id == answer_id:
                return answer
        raise GoogleError("not_found", status=404)

    def accept_suggestions(self, file_id: str, only: str | None = None) -> None:
        """The Doc's owner accepting every pending suggestion, or ``only`` the changes that
        insert this text: they become the Doc's text, the others move with it and stay
        pending, and the revision moves (D-54)."""
        doc = self.docs[file_id]
        pending = []
        for suggestion in doc.get("suggestions", []):
            taken = [e for e in suggestion["edits"] if only is None or e.insert_text == only]
            doc["paragraphs"] = _fake_apply_edits(doc["paragraphs"], taken)
            left = [
                edit.moved(
                    sum(
                        utf16_len(t.insert_text) - (t.delete_end - t.delete_start)
                        for t in taken
                        if t.old_range[0] < edit.old_range[0]
                    )
                )
                for edit in suggestion["edits"]
                if edit not in taken
            ]
            if left:
                pending.append(_fake_suggestion(suggestion["id"], left, doc["paragraphs"]))
        doc["suggestions"] = pending
        doc["revision_id"] = uuid.uuid4().hex
        self.set_drive_version(file_id, doc["revision_id"])
        self.drive_content[file_id] = [
            DriveSection(
                "", "".join(p["text"] for p in doc["paragraphs"] if p.get("kind") != "table")
            )
        ]


def accounts_from_settings(
    project_id: str | None,
    service_account_key: str | None,
    oauth_client_id: str | None = None,
    oauth_client_secret: str | None = None,
) -> RealGoogleAccounts | None:
    """The deployment's Google client, or None when either setting is unset: Drive is
    then not set up on this deployment. A malformed key raises ``GoogleError`` here,
    at start-up, never at the first click. The OAuth client (D-53) lets the client trade
    an agent user's refresh token for an access token; without it only service accounts
    work."""
    if not project_id or not service_account_key:
        return None
    return RealGoogleAccounts(
        project_id,
        service_account_key,
        oauth_client_id=oauth_client_id,
        oauth_client_secret=oauth_client_secret,
    )
