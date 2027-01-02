"""Work an agent does by itself: what a definition says about it.

A trigger is what to do (``ask``), what starts it (``starts``: a time, or something that happens in
a system the agent reads), where to post it (``post_to``, or a
direct message to its owner) and whose access to the agent it runs under (``owner``). The
owner is never what a form or a file says: ``settle`` sets it to the person who saves a
trigger that is new or changed. ``config.parse_agent`` reads the stored shape through
``parse_triggers``; ``trigger_entry`` writes it. What happened to a trigger is kept in
``trigger_store``.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from functools import cached_property
from typing import Any
from zoneinfo import ZoneInfo

WEEK = {
    "mon": "Monday",
    "tue": "Tuesday",
    "wed": "Wednesday",
    "thu": "Thursday",
    "fri": "Friday",
    "sat": "Saturday",
    "sun": "Sunday",
}
_WEEKDAYS = ("mon", "tue", "wed", "thu", "fri")
MAX_TRIGGERS = 10
MAX_ASK = 2000
TRIGGER_ID = re.compile(r"tr-[0-9a-f]{8}")
_TIME = re.compile(r"([01][0-9]|2[0-3]):[0-5][0-9]")
_MINUTES_A_DAY = 24 * 60
_TRIGGER_KEYS = frozenset({"id", "owner", "schedule", "when", "ask", "post_to"})
_SCHEDULE_KEYS = frozenset({"days", "time", "timezone"})
_WHEN_KEYS = frozenset({"kind", "source"})


def known_zone(name: str) -> ZoneInfo | None:
    """None when this machine doesn't know the zone."""
    try:
        return ZoneInfo(name)
    except (KeyError, ValueError, OSError):
        return None


def plain_id(notion_id: str) -> str:
    """Notion writes one ID with and without hyphens."""
    return notion_id.replace("-", "").strip().lower()


@dataclass(frozen=True)
class EventKind:
    """One kind of thing that starts work, in people's words. ``trigger_sources`` reads it."""

    words: str  # when it starts, before the name of what it watches
    source: str  # what it watches: "list", "form" or "folder"
    thing: str  # one of what comes in
    connector: str
    system: str  # the connector's name
    not_ours: str = ""  # what it leaves out because an agent did it
    stored_id: Callable[[str], str] = str.strip  # how the ID of what it watches is stored
    unwatched: str = ""  # what else the review says it leaves out
    counts: str = ""  # when one that came in counts, if not at once
    # Its looks tell what is new only by what was seen before, so that stays while it is watched.
    keeps_seen: bool = False

    def some(self, count: int) -> str:
        """For example "1 new item" or "3 new items"."""
        return f"{count} {self.thing}{'' if count == 1 else 's'}"

    @property
    def notes(self) -> list[str]:
        """What whoever sets it up should know of what counts, one sentence each."""
        left_out = f"{self.not_ours} don't count" if self.not_ours else ""
        said = (left_out, self.counts, self.unwatched)
        return [f"{s[:1].upper()}{s[1:]}." for s in said if s]


KINDS = {
    "notion_new": EventKind(
        words="each time a new item comes into",
        source="list",
        thing="new item",
        connector="notion",
        system="Notion",
        not_ours="items an agent made",
        stored_id=plain_id,
    ),
    "notion_changed": EventKind(
        words="each time an item changes in",
        source="list",
        thing="changed item",
        connector="notion",
        system="Notion",
        not_ours="changes an agent made",
        counts="a changed item counts once nobody has changed it for five minutes",
        stored_id=plain_id,
    ),
    "drive_file": EventKind(
        words="each time a file comes into",
        source="folder",
        thing="new file",
        connector="drive",
        system="Google Drive",
        not_ours="files an agent made",
        unwatched="sub-folders aren't watched",
        keeps_seen=True,
    ),
    "form_answer": EventKind(
        words="each time someone answers",
        source="form",
        thing="answer",
        connector="drive",
        system="Google Drive",
    ),
}


# Begins the name of a watch of which what was seen is never removed by age (``retention``).
KEPT = "kept:"


def _sha256(parts: list[Any]) -> str:
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


class BadTrigger(ValueError):
    """A trigger of a definition is malformed, or names one that is not there."""


@dataclass(frozen=True)
class TriggerSchedule:
    days: tuple[str, ...]  # keys of WEEK, in week order, at least one
    time: str  # "HH:MM", 24 hours
    timezone: str  # an IANA name

    @cached_property
    def sha256(self) -> str:
        """Names this schedule, so that a run started for another one can tell."""
        return _sha256([list(self.days), self.time, self.timezone])

    def words(self, city: bool = False) -> str:
        """For example "every Monday at 09:00 (Asia/Singapore)"; with ``city`` the zone is
        "Singapore", as people in Slack read it."""
        if len(self.days) == len(WEEK):
            days = "day"
        elif self.days == _WEEKDAYS:
            days = "weekday"
        else:
            *most, last = (WEEK[day] for day in self.days)
            days = f"{', '.join(most)} and {last}" if most else last
        zone = self.timezone.rpartition("/")[2].replace("_", " ") if city else self.timezone
        return f"every {days} at {self.time} ({zone})"

    def _moment(self, day: date, zone: ZoneInfo) -> datetime | None:
        """When the clock there first shows ``time`` that day, in UTC. None on a day on which
        daylight saving skips it."""
        shown = datetime.combine(day, time.fromisoformat(self.time), tzinfo=zone)
        moment = shown.astimezone(UTC)
        exists = moment.astimezone(zone).replace(tzinfo=None) == shown.replace(tzinfo=None)
        return moment if exists else None

    def nominal_date(self, started: datetime) -> date:
        """The local date of the last time the clock there showed ``time`` at or before
        ``started``. An hour that daylight saving repeats is one date; a day on which it skips
        the time is no date."""
        zone = ZoneInfo(self.timezone)
        day = started.astimezone(zone).date()
        while (moment := self._moment(day, zone)) is None or moment > started:
            day -= timedelta(days=1)
        return day

    @property
    def zone(self) -> ZoneInfo | None:
        """None when this machine doesn't know the zone, which a stored one may be."""
        return known_zone(self.timezone)

    def _ahead(self, now: datetime, count: int) -> Iterator[tuple[date, datetime | None]]:
        """Its days among the next ``count``, today first, each with its ``_moment``."""
        if (zone := self.zone) is None:
            return
        today = now.astimezone(zone).date()
        for day in (today + timedelta(days=n) for n in range(count)):
            if tuple(WEEK)[day.weekday()] in self.days:
                yield day, self._moment(day, zone)

    def next_after(self, now: datetime) -> datetime | None:
        """When it is next due, in its own zone; None when that zone is not known."""
        # A weekly one whose day has passed and whose next one is skipped comes after 14 days.
        moments = (moment for _, moment in self._ahead(now, 15))
        due = next((m for m in moments if m is not None and m > now), None)
        return None if due is None else due.astimezone(self.zone)

    def skipped_day(self, now: datetime) -> date | None:
        """The first of its days within a year on which daylight saving skips ``time``."""
        return next((day for day, moment in self._ahead(now, 366) if moment is None), None)


@dataclass(frozen=True)
class TriggerWhen:
    """Something that happens in a list, form or folder the agent was granted."""

    kind: str  # a key of ``KINDS``
    source: str  # the ID of the list, form or folder, as ``EventKind.stored_id`` writes it

    @property
    def event(self) -> EventKind:
        return KINDS[self.kind]

    def watches(self, grant_id: str) -> bool:
        return self.event.stored_id(grant_id) == self.source

    @cached_property
    def sha256(self) -> str:
        """Names what is watched: another kind or source is another watch."""
        kept = KEPT if self.event.keeps_seen else ""
        return kept + _sha256([self.kind, self.source])


@dataclass(frozen=True)
class Trigger:
    """``starts`` is its schedule or what it watches: exactly one of the two fields is set.
    Histories of tasks hold an agent's triggers, so a field here is never renamed."""

    trigger_id: str
    owner: str  # a Slack user ID, written by the runtime
    schedule: TriggerSchedule | None
    ask: str
    post_to: str = ""  # a channel ID, or empty for a direct message to the owner
    when: TriggerWhen | None = None

    def __post_init__(self) -> None:
        if (self.schedule is None) == (self.when is None):
            raise ValueError("a trigger has a schedule or a when, exactly one")

    @property
    def starts(self) -> TriggerSchedule | TriggerWhen:
        starts = self.schedule or self.when
        assert starts is not None
        return starts

    def words(self, source: str, city: bool = False) -> str:
        """When it runs. ``source`` is the name of what it watches, which people wrote:
        the caller has escaped it for where the words go (``AgentVersion.starts_words``)."""
        if self.when is not None:
            return f"{self.when.event.words} {source}"
        assert self.schedule is not None
        return self.schedule.words(city)


def _fields(what: str, raw: Any, allowed: frozenset[str]) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise BadTrigger(f"{what} must be a mapping")
    if unknown := [key for key in raw if key not in allowed]:
        raise BadTrigger(f"{what} has an unknown field '{unknown[0]}'")
    return raw


def _parse_time(raw: Any) -> str:
    # YAML reads an unquoted 10:30 or 9:00 as a number in base 60.
    if type(raw) is int and 0 <= raw < _MINUTES_A_DAY:
        return f"{raw // 60:02d}:{raw % 60:02d}"
    if not isinstance(raw, str) or not _TIME.fullmatch(raw):
        raise BadTrigger("'time' must be HH:MM, like 09:00")
    return raw


def _parse_timezone(raw: Any, strict: bool) -> str:
    if not isinstance(raw, str) or not raw:
        raise BadTrigger("'timezone' must be a time zone's name, like Asia/Singapore")
    if strict:
        try:
            ZoneInfo(raw)
        except (KeyError, ValueError, OSError) as err:
            raise BadTrigger(f"there is no time zone {raw!r}") from err
    return raw


def _parse_schedule(raw: Any, strict: bool) -> TriggerSchedule:
    block = _fields("'schedule'", raw, _SCHEDULE_KEYS)
    days = block.get("days")
    if not isinstance(days, list) or not days or any(d not in tuple(WEEK) for d in days):
        raise BadTrigger(f"'days' must list at least one of {', '.join(WEEK)}")
    return TriggerSchedule(
        days=tuple(day for day in WEEK if day in days),
        time=_parse_time(block.get("time")),
        timezone=_parse_timezone(block.get("timezone"), strict),
    )


def _parse_when(raw: Any) -> TriggerWhen:
    block = _fields("'when'", raw, _WHEN_KEYS)
    kind, source = block.get("kind"), block.get("source")
    if not isinstance(kind, str) or kind not in KINDS:
        raise BadTrigger(f"'kind' must be one of {', '.join(KINDS)}")
    if not isinstance(source, str) or not source.strip():
        raise BadTrigger("'source' must be the ID of a list, form or folder the agent uses")
    return TriggerWhen(kind, KINDS[kind].stored_id(source))


def _parse_starts(block: dict[str, Any], strict: bool) -> TriggerSchedule | TriggerWhen:
    if ("schedule" in block) == ("when" in block):
        raise BadTrigger("each one needs either 'schedule' or 'when'")
    if "when" in block:
        return _parse_when(block["when"])
    return _parse_schedule(block["schedule"], strict)


def _parse_trigger(raw: dict[str, Any], strict: bool) -> Trigger:
    block = _fields("each one", raw, _TRIGGER_KEYS)
    trigger_id, owner, ask = block.get("id"), block.get("owner"), block.get("ask")
    if not isinstance(trigger_id, str) or not TRIGGER_ID.fullmatch(trigger_id):
        raise BadTrigger("'id' must be tr- and 8 characters from 0-9 and a-f")
    if not isinstance(owner, str) or not owner:
        raise BadTrigger("'owner' is missing")
    if not isinstance(ask, str) or not 1 <= len(ask.strip()) <= MAX_ASK:
        raise BadTrigger(f"'ask' must be text of 1 to {MAX_ASK} characters")
    post_to = block.get("post_to") or ""
    if not isinstance(post_to, str):
        raise BadTrigger("'post_to' must be a Slack channel ID")
    starts = _parse_starts(block, strict)
    schedule, when = (starts, None) if isinstance(starts, TriggerSchedule) else (None, starts)
    return Trigger(trigger_id, owner, schedule, ask.strip(), post_to, when)


def _entries(raw: Any) -> list[Any]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise BadTrigger("must be a list")
    if len(raw) > MAX_TRIGGERS:
        raise BadTrigger(f"at most {MAX_TRIGGERS}")
    return raw


def parse_triggers(raw: Any, *, strict: bool = True) -> tuple[Trigger, ...]:
    """The stored ``triggers`` of a definition. Not strict, a time zone this machine doesn't
    know is kept: one that is gone stops its trigger, not every agent of the tenant."""
    triggers = tuple(_parse_trigger(item, strict) for item in _entries(raw))
    if len({t.trigger_id for t in triggers}) != len(triggers):
        raise BadTrigger("the same 'id' is there more than once")
    return triggers


def trigger_entry(trigger: Trigger) -> dict[str, Any]:
    """The stored shape, the inverse of ``parse_triggers`` for one."""
    starts: dict[str, Any]
    if isinstance(trigger.starts, TriggerWhen):
        starts = {"when": {"kind": trigger.starts.kind, "source": trigger.starts.source}}
    else:
        schedule = trigger.starts
        starts = {
            "schedule": {
                "days": list(schedule.days),
                "time": schedule.time,
                "timezone": schedule.timezone,
            }
        }
    return {
        "id": trigger.trigger_id,
        "owner": trigger.owner,
        **starts,
        "ask": trigger.ask,
        **({"post_to": trigger.post_to} if trigger.post_to else {}),
    }


def settle(
    raw: Any, before: tuple[Trigger, ...], actor: str, new_id: Callable[[int], str]
) -> tuple[Trigger, ...]:
    """The triggers of a definition ``actor`` saves over one that had ``before``.

    One that is new or changed is the actor's, whatever owner ``raw`` names; an unchanged one
    keeps its owner. One without an ID is new and gets ``new_id`` of its place in the list. An
    ID that was not there before is refused."""
    had = {t.trigger_id: t for t in before}
    settled = []
    for position, item in enumerate(_entries(raw)):
        block = _fields("each one", item, _TRIGGER_KEYS)
        named = block.get("id")
        if named is not None and (not isinstance(named, str) or named not in had):
            raise BadTrigger(f"there is no {named!r} in this draft; leave 'id' out to add one")
        trigger_id = named or new_id(position)
        trigger = _parse_trigger({**block, "id": trigger_id, "owner": actor}, strict=True)
        was = had.get(trigger_id)
        same = was is not None and replace(trigger, owner=was.owner) == was
        settled.append(was if same else trigger)
    return tuple(settled)


def settle_copy(
    copied: tuple[Trigger, ...], live: tuple[Trigger, ...], actor: str
) -> tuple[Trigger, ...]:
    """The triggers of a new draft ``actor`` copies from a version. Only one that is on now,
    exactly as it is, keeps its owner: copying brings nothing back in somebody else's name."""
    return tuple(t if t in live else replace(t, owner=actor) for t in copied)
