"""The draft of a calendar change: its rules, what an edit may change, and how it is shown.

A draft is the exact change a person approves. Its times are instants with the calendar's own
offset, made from the local times the model or the person wrote; the card shows those instants
and Google is sent them. Every way in (the model's call, the Edit form, the saved edit) goes
through ``event_text``, ``event_times`` and ``guest_list``, so all three refuse the same things.
A refusal never quotes a title, a place, a description or an address: the model's copy of it
passes through workflow history.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime, tzinfo
from typing import Any

from agentos.connectors.base import ConnectorError
from agentos.connectors.google_calendar import CalendarEvent, zone_or_none
from agentos.hidden_text import has_hidden
from agentos.models import EDITABLE_FIELDS, INVITE_TO_EVENT, MAX_GUESTS, MOVE_EVENT, field_error

# The fields of an event that may stay empty.
OPTIONAL_FIELDS = frozenset({"place", "description"})
PAST_TEXT = "That start is in the past."
_LOCAL = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
# Plain letters only: an address in another alphabet can look like a colleague's.
_ADDRESS = re.compile(
    r"[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+(\.[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+)*"
    r"@([A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z][A-Za-z0-9-]{0,61}[A-Za-z0-9]"
)


class DraftProblem(ConnectorError):
    """Why an event can't be drafted as asked. ``field`` is the input that has to change."""

    def __init__(self, field: str, text: str):
        super().__init__(text)
        self.field = field


def _checked(kind: str, field: str, value: Any) -> str:
    if not isinstance(value, str):
        raise DraftProblem(field, f"'{field}' must be text.")
    text = value.strip()
    if not text and field not in OPTIONAL_FIELDS:
        raise DraftProblem(field, f"'{field}' can't be empty.")
    if has_hidden(text):
        raise DraftProblem(field, f"'{field}' holds characters nobody can see. Write it again.")
    if problem := field_error(kind, field, text):
        raise DraftProblem(field, problem)
    return text


def event_text(kind: str, values: Mapping[str, Any]) -> dict[str, str]:
    """The title, place and description of a new event."""
    # A title and a place are one line, in Google Calendar and on the card.
    return {
        "title": " ".join(_checked(kind, "title", values.get("title", "")).split()),
        "place": " ".join(_checked(kind, "place", values.get("place") or "").split()),
        "description": _checked(kind, "description", values.get("description") or ""),
    }


def _instant(field: str, value: Any, zone: tzinfo) -> datetime:
    text = value.strip() if isinstance(value, str) else ""
    if _DAY.fullmatch(text):
        raise DraftProblem(field, "I can't make or move all-day events. Give a start and an end.")
    try:
        local = datetime.fromisoformat(text) if _LOCAL.fullmatch(text) else None
    except ValueError:
        local = None
    if local is None:
        raise DraftProblem(
            field, f"'{field}' must be a date and time like 2027-01-31 14:30, without a zone."
        )
    first, second = local.replace(tzinfo=zone), local.replace(tzinfo=zone, fold=1)
    try:
        back = first.astimezone(UTC).astimezone(zone).replace(tzinfo=None)
    except OverflowError as err:  # the first or the last day a date can name
        raise DraftProblem(field, f"I can't use the date in '{field}'.") from err
    if back != local:
        raise DraftProblem(field, f"The clock skips '{field}': it is put forward then.")
    if first.utcoffset() != second.utcoffset():
        raise DraftProblem(
            field, f"The clock shows '{field}' twice, because it is put back then. Use another."
        )
    # The offset itself, so what is stored means one instant whatever the zone's rules become.
    return datetime.fromisoformat(first.isoformat())


def event_times(values: Mapping[str, Any], zone: tzinfo, now: datetime) -> dict[str, str]:
    """The start and end as instants, written with the calendar's offset at that time."""
    start, end = (_instant(name, values.get(name), zone) for name in ("start", "end"))
    if start <= now:
        raise DraftProblem("start", PAST_TEXT)
    if end <= start:
        raise DraftProblem("end", "'end' must be later than 'start'.")
    return {"start": start.isoformat(), "end": end.isoformat()}


def guest_list(values: Any) -> list[str]:
    """The guests' addresses, each once, in the order given."""
    found: dict[str, str] = {}
    for number, value in enumerate(values if isinstance(values, list) else [], 1):
        address = value.strip() if isinstance(value, str) else ""
        local = address.partition("@")[0]
        if len(address) > 254 or len(local) > 64 or not _ADDRESS.fullmatch(address):
            raise DraftProblem("guests", f"Guest {number} is not an email address.")
        found.setdefault(address.lower(), address)
    if not found:
        raise DraftProblem("guests", "Name at least one guest by email address.")
    if len(found) > MAX_GUESTS:
        raise DraftProblem("guests", f"I can invite at most {MAX_GUESTS} people to one event.")
    guests = list(found.values())
    _checked(INVITE_TO_EVENT, "guests", "\n".join(guests))
    return guests


def check_moves(draft: Mapping[str, Any]) -> None:
    """Refuse a move that leaves the event where it is."""

    def times(start: str, end: str) -> list[datetime]:
        return [datetime.fromisoformat(draft[name]) for name in (start, end)]

    if times("start", "end") == times("old_start", "old_end"):
        raise DraftProblem("start", "The event is already at that time.")


# --- the Edit form ----------------------------------------------------------------------


def _form_time(instant: str) -> str:
    return f"{datetime.fromisoformat(instant):%Y-%m-%d %H:%M}"


def event_fields(kind: str, draft: Mapping[str, Any]) -> dict[str, str]:
    """The draft as the Edit form shows it."""
    shown = {**draft, "start": _form_time(draft["start"]), "end": _form_time(draft["end"])}
    shown["guests"] = "\n".join(draft.get("guests", []))
    return {name: shown[name] for name in EDITABLE_FIELDS[kind]}


def edited_event(kind: str, draft: dict, fields: Mapping[str, Any], now: datetime) -> dict:
    """The draft with what a person saved in the form, checked as the first draft was."""
    zone = zone_or_none(draft["time_zone"])
    if zone is None:
        raise DraftProblem("start", "I don't know this calendar's time zone.")
    edited = draft | event_times(fields, zone, now)
    if kind == MOVE_EVENT:
        check_moves(edited)
    else:
        edited |= event_text(kind, fields)
    if kind == INVITE_TO_EVENT:
        lines = re.split(r"[\s,;]+", str(fields.get("guests") or "").strip())
        edited["guests"] = guest_list([line for line in lines if line])
    return edited


# --- how it is shown ----------------------------------------------------------------------


def when_text(start: str, end: str, zone: str) -> str:
    """Start and end with their weekday, date, offset and zone."""
    first, last = datetime.fromisoformat(start), datetime.fromisoformat(end)

    def day(at: datetime) -> str:
        return f"{at:%A}, {at.day} {at:%B %Y}"

    if first.date() == last.date() and first.utcoffset() == last.utcoffset():
        return f"{day(first)}, {first:%H:%M} to {last:%H:%M} ({zone}, UTC{first:%:z})"
    return (
        f"{day(first)}, {first:%H:%M} (UTC{first:%:z}) to "
        f"{day(last)}, {last:%H:%M} (UTC{last:%:z}), {zone}"
    )


def as_shown(event: CalendarEvent) -> str:
    """A hash of what the card of a move shows of the event. Google's own version of an event
    also changes when a guest only replies; this does not."""

    def moment(at: datetime | date) -> str:
        return (at.astimezone(UTC) if isinstance(at, datetime) else at).isoformat()

    facts = (
        event.title,
        moment(event.start),
        moment(event.end),
        sorted(g.lower() for g in event.guests),
        event.private,
        event.guests_hidden,
    )
    return hashlib.sha256(json.dumps(facts).encode()).hexdigest()
