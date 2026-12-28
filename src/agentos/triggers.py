"""Work an agent does by itself, on a schedule: what a definition says about it.

A trigger is what to do (``ask``), when (``schedule``), where to post it (``post_to``, or a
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
_TRIGGER_KEYS = frozenset({"id", "owner", "schedule", "ask", "post_to"})
_SCHEDULE_KEYS = frozenset({"days", "time", "timezone"})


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
        text = json.dumps([list(self.days), self.time, self.timezone], separators=(",", ":"))
        return hashlib.sha256(text.encode()).hexdigest()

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
        try:
            return ZoneInfo(self.timezone)
        except (KeyError, ValueError, OSError):
            return None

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
class Trigger:
    trigger_id: str
    owner: str  # a Slack user ID, written by the runtime
    schedule: TriggerSchedule
    ask: str
    post_to: str = ""  # a channel ID, or empty for a direct message to the owner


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
    schedule = _parse_schedule(block.get("schedule"), strict)
    return Trigger(trigger_id, owner, schedule, ask.strip(), post_to)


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
    schedule = trigger.schedule
    return {
        "id": trigger.trigger_id,
        "owner": trigger.owner,
        "schedule": {
            "days": list(schedule.days),
            "time": schedule.time,
            "timezone": schedule.timezone,
        },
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
