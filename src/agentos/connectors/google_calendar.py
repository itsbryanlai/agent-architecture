"""What Google Calendar answers, parsed: calendars, events, busy times and its errors.

The calls themselves are in ``google_iam`` (the deployment's one Google client). An event is a
``CalendarEvent``, never a ``NotionItem``: its times, its zone and whether it is private decide
how it may be shown.
"""

from __future__ import annotations

import base64
import binascii
import itertools
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, tzinfo
from urllib.parse import parse_qs, unquote, urlsplit
from zoneinfo import ZoneInfo

# What an event marked private, or one the agent may only see as busy, is called everywhere.
PRIVATE_TITLE = "a private event"
NO_TITLE = "(no title)"

CALENDAR_REFUSED_TEXT = (
    "Google refused this account's access: the calendar is no longer shared with its address, "
    "or the Calendar API is not enabled on the project."
)
CALENDAR_NOT_FOUND_TEXT = (
    "Google could not find that calendar. It may not be shared with the agent's address."
)


def _refusal_words(code: str, status: int | None) -> str | None:
    """What Calendar's own refusals mean. None for any other failure (the sign-in, the
    deployment, Google itself), which keeps the Google client's words."""
    if code == "permission_denied" and status in (401, 403):
        return CALENDAR_REFUSED_TEXT
    return CALENDAR_NOT_FOUND_TEXT if status in (404, 410) else None


class CalendarError(Exception):
    """A Google Calendar call failed. Its own type, so it is never read as a Drive error.

    ``code``, ``status``, ``retry_after`` and ``reason`` are as on ``GoogleError``. The message
    is plain words: never Google's body, a calendar's address or a token."""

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
        super().__init__(
            _refusal_words(code, status) or words or "Google Calendar could not be read. Try again."
        )


@dataclass(frozen=True)
class CalendarInfo:
    """One calendar as the agent's address sees it. ``role`` is Google's ``accessRole``."""

    id: str
    name: str
    time_zone: str
    role: str


@dataclass(frozen=True)
class CalendarEvent:
    """One event. An all-day event has dates, and ``end`` is the day after its last one, as
    Google gives it; any other has times with an offset. ``role`` is the agent's access to the
    calendar it is on."""

    id: str
    title: str = field(repr=False)
    start: datetime | date
    end: datetime | date
    zone: str
    url: str = field(default="", repr=False)
    guests: tuple[str, ...] = field(default=(), repr=False)
    private: bool = False
    etag: str = ""
    role: str = ""

    @property
    def all_day(self) -> bool:
        return not isinstance(self.start, datetime)

    @property
    def shown_title(self) -> str:
        """The title as anybody may see it."""
        return PRIVATE_TITLE if self.private else (self.title.strip() or NO_TITLE)


@dataclass(frozen=True)
class EventPage:
    """The events of a stretch of time, by start, and whether there are more."""

    events: list[CalendarEvent]
    more: bool
    time_zone: str


@dataclass(frozen=True)
class Busy:
    start: datetime
    end: datetime


def _moment(raw: dict) -> datetime | date:
    if "dateTime" in raw:
        at = datetime.fromisoformat(raw["dateTime"])
        if at.tzinfo is None:
            raise ValueError("a time without an offset")
        return at
    return date.fromisoformat(raw["date"])


def parse_event(raw: dict, zone: str, role: str) -> CalendarEvent:
    """One item of ``events.list``. With free/busy access only, Google leaves the title out:
    such an event reads as private, not as one without a title."""
    return CalendarEvent(
        id=raw["id"],
        title=raw.get("summary") or "",
        start=_moment(raw["start"]),
        end=_moment(raw["end"]),
        zone=zone,
        url=raw.get("htmlLink") or "",
        guests=tuple(g["email"] for g in raw.get("attendees") or () if g.get("email")),
        private=raw.get("visibility") in ("private", "confidential") or role == "freeBusyReader",
        etag=raw.get("etag") or "",
        role=role,
    )


def parse_busy(raw: dict) -> Busy:
    start, end = datetime.fromisoformat(raw["start"]), datetime.fromisoformat(raw["end"])
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("a time without an offset")
    return Busy(start, end)


def zone_or_none(name: str) -> tzinfo | None:
    """The time zone Google names, or None when this system does not know it."""
    try:
        return ZoneInfo(name) if name else None
    except (KeyError, ValueError, OSError):
        return None


def free_times(
    busy: list[Busy], start: datetime, end: datetime, shortest: timedelta
) -> list[tuple[datetime, datetime]]:
    """The stretches between ``start`` and ``end`` in which nothing is busy, at least
    ``shortest`` long. All in the zone of ``start``; lengths are real time, so a clock change
    neither adds nor hides an hour."""
    free = []
    at = start.timestamp()
    last = end.timestamp()
    for taken in sorted(busy, key=lambda b: b.start.timestamp()) + [Busy(end, end)]:
        until = min(taken.start.timestamp(), last)
        if until - at >= shortest.total_seconds():
            free.append(
                (
                    datetime.fromtimestamp(at, start.tzinfo),
                    datetime.fromtimestamp(until, start.tzinfo),
                )
            )
        at = max(at, taken.end.timestamp())
    return free


# --- naming a calendar ----------------------------------------------------------------

# A calendar's ID is an address: a person's, or one Google made up for the calendar.
CALENDAR_ID = re.compile(r"[a-z0-9._%+#'-]{1,128}@[a-z0-9-]+(\.[a-z0-9-]+){1,8}")
_HOSTS = ("calendar.google.com", "www.google.com")


def _from_base64(value: str) -> str:
    try:
        return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4)).decode()
    except (binascii.Error, ValueError):
        return ""


def calendar_id(ref: str) -> str | None:
    """The ID a pasted address or Google Calendar link names, or None.

    Google's links carry it as ``cid`` (plain or base64), as ``src``, after ``/ical/``, or
    after ``/settings/calendar/`` (base64)."""
    ref = ref.strip()
    candidates = [ref]
    if "://" in ref:
        try:
            link = urlsplit(ref)
        except ValueError:
            return None
        if link.hostname not in _HOSTS:
            return None
        query = parse_qs(link.query)
        candidates = query.get("cid", []) + query.get("src", [])
        parts = link.path.split("/")
        for before in ("ical", "calendar"):
            candidates += [unquote(b) for a, b in itertools.pairwise(parts) if a == before]
        candidates += [_from_base64(c) for c in candidates]
    for candidate in candidates:
        if CALENDAR_ID.fullmatch(candidate.lower()):
            return candidate.lower()
    return None
