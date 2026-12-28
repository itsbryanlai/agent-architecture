"""The pages' words for work an agent does by itself, and the form that adds one.

Pure: ``web_ui`` reads what is stored and hands it in. People never read "trigger", a reason
code or a time zone's offset here.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, tzinfo
from functools import cache
from typing import Any
from zoneinfo import available_timezones

from agentos import trigger_store as store
from agentos.assistant import NO_AGENT
from agentos.budgets import SPEND_UNKNOWN
from agentos.budgets import STOP_REASON as BUDGET_REACHED
from agentos.config import AgentVersion, ConfigError, watchable, watched_name
from agentos.connectors.manifest import ToolSpec
from agentos.hidden_text import mark_hidden, read_as
from agentos.proposals import labels_by_approver, proposable
from agentos.switches import SWITCHED_OFF
from agentos.trigger_watches import FAILURES_TO_TELL, Standing
from agentos.triggers import KINDS, MAX_ASK, WEEK, Trigger, TriggerWhen

DM = "dm"  # the form's value for a direct message to whoever adds the work
# The form's values for when the work runs.
BY_SCHEDULE, BY_EVENT = "schedule", "event"
LOOKS = "It looks every five minutes."

# Why a run was skipped, after "Skipped: ".
SKIPPED_WORDS = {
    store.OFF: "work agents do by themselves was turned off here.",
    store.NOT_SERVED: "this workspace was turned off.",
    store.NOT_LIVE: "the agent didn't do this work any more.",
    store.AGENT_OFF: "the agent was turned off.",
    store.AGENT_UNAVAILABLE: "the agent couldn't read something it was given.",
    store.REPLACED: "the agent was changed after this run started.",
    store.LATE: "it was more than an hour late.",
    store.PLACE_PAUSED: "the agent was paused in that channel. Someone has to confirm who can see "
    "it there.",
    store.ENDED: "it was stopped before it could post.",
    store.OWNER_GONE: "whoever set it up may no longer use the agent.",
    store.PLACE: "the agent may no longer post there.",
    store.ALREADY: "it had already run for that day.",
    store.PAUSED: "it was paused.",
    store.DAY_LIMIT: "it had already run as often as it may in a day. It starts again the next "
    "day.",
    store.TRIGGER_LIMIT: "it reached its limit for the month, or what some of it cost isn't "
    "known. It starts again next month.",
    store.TENANT_LIMIT: "everything agents do by themselves here reached the limit for the month, "
    "or what some of it cost isn't known. It starts again next month.",
    store.NO_PLACE: "too much other work was under way.",
    SWITCHED_OFF: "the agent was turned off or couldn't read something it was given.",
    BUDGET_REACHED: "a budget for the month was used up.",
    SPEND_UNKNOWN: "some of this month's cost isn't known, so the budget couldn't be checked.",
    NO_AGENT: "no agent could answer.",
}
# Why a run failed, after "Failed: ".
FAILED_WORDS = {
    store.TOO_LONG: "it took too long. Ask for less at once.",
    store.STEP_LIMIT: "it needed more steps than the agent may take. Ask for less at once.",
    store.NO_ANSWER: "the agent gave no answer.",
    store.ERROR: "something went wrong on our side. The next run tries again.",
    store.SPEND_NOT_STORED: "what it cost couldn't be recorded, so it doesn't run again this month.",
}
# Why what came in doesn't start a run now, after how much waits.
WAITS_WORDS = {
    store.DAY_LIMIT: "It has run as often as it may in a day. It starts again the next day.",
    store.TRIGGER_LIMIT: "It reached its limit for the month, or what some of it cost isn't "
    "known. It starts again next month.",
    store.TENANT_LIMIT: "Everything agents do by themselves here reached the limit for the month, "
    "or what some of it cost isn't known. It starts again next month.",
    store.SPACED: "It has had half of the day's runs, so the rest are spread over the day.",
    store.NO_PLACE: "Too much other work is under way. It starts once that is done.",
    store.NO_CHANGES: "Changes it proposed still wait for approval. It starts again once they are "
    "decided.",
    store.PLACE_PAUSED: "The agent is paused in that channel. Someone has to confirm who can see "
    "it there.",
}


@dataclass(frozen=True)
class RunRow:
    when: str
    words: str


@dataclass(frozen=True)
class WorkRow:
    """One thing an agent does by itself, as the agent's page lists it. ``state`` is "" for
    one that is not published."""

    trigger: Trigger
    state: str = ""
    tone: str = ""
    why: str = ""
    next: str = ""
    waits: str = ""
    runs: tuple[RunRow, ...] = ()
    paused: bool = False
    may_pause: bool = False


def _when(at: datetime, zone: tzinfo) -> str:
    local = at.astimezone(zone)
    return f"{local.day} {local:%B %Y}, {local:%H:%M}"


def _zone(trigger: Trigger, owners: tzinfo) -> tzinfo:
    """The time zone of the work: its schedule's, or for work with none its owner's."""
    return owners if trigger.schedule is None else trigger.schedule.zone or UTC


def run_row(run: store.TriggerRun, trigger: Trigger, now: datetime, owners: tzinfo = UTC) -> RunRow:
    """When a run was, in the time zone of the work, and how it ended."""
    when = _when(run.started_at, _zone(trigger, owners))
    reason = run.reason or ""
    if run.outcome == store.POSTED:
        return RunRow(when, "Posted.")
    if run.outcome == store.SILENT:
        return RunRow(when, "Had nothing to tell, so it posted nothing.")
    if run.outcome == store.SKIPPED:
        why = SKIPPED_WORDS.get(reason, "it couldn't run then.")
        return RunRow(when, f"Skipped: {why}")
    if run.outcome == store.FAILED:
        return RunRow(when, f"Failed: {FAILED_WORDS.get(reason, FAILED_WORDS[store.ERROR])}")
    if now - run.started_at < store.PLACE_HELD:
        return RunRow(when, "Under way.")
    return RunRow(when, "Stopped, and how it ended isn't known.")


def pause_words(
    state: store.TriggerState,
    trigger: Trigger,
    name: Callable[[str], str],
    owners: tzinfo = UTC,
) -> str:
    """Why work is paused and what to do about it."""
    match state.paused_reason:
        case store.BY_PERSON:
            paused = state.paused_at
            at = "" if paused is None else f" on {_when(paused, _zone(trigger, owners))}"
            return f"{name(state.paused_by or '')} paused it{at}."
        case store.KEPT_FAILING:
            return (
                f"It failed {store.FAILURES_TO_PAUSE} times in a row. See below what went wrong, "
                "then resume it."
            )
        case store.OWNER_GONE:
            return (
                f"{name(trigger.owner)}, who set it up, may no longer use this agent. To keep it, "
                "remove it and add it again: it is then set up by you."
            )
        case store.PLACE:
            return (
                "The agent may no longer post there. Let it answer there again and resume it, or "
                "remove it and add it again for another place."
            )
    return "Resume it to let it run again."


def turned_off_here(trigger: Trigger, *, works: bool, events: bool) -> str:
    """Why nothing of this kind runs in this deployment, or ""."""
    if not works:
        return "Work agents do by themselves is turned off here."
    if trigger.when is not None and not events:
        return "Work that starts when something happens is turned off here."
    return ""


def source_problem(agent: AgentVersion, trigger: Trigger, held_up: str = "") -> str:
    """Why this work isn't started by what it watches, and what to do about it, or ""."""
    if trigger.when is None:
        return ""
    event = trigger.when.event
    if watched_name(agent.grants, trigger.when) is None:
        return (
            f"The agent no longer uses the {event.source} this waits for, so it can't start. Let "
            f"it use that {event.source} again, or remove this."
        )
    if held_up == SWITCHED_OFF:
        return f"{event.system} is turned off here, so it can't start until an admin turns it on."
    return ""


def unread_words(trigger: Trigger, failed_looks: int) -> str:
    """That nothing new is found because the looks fail, and what to do about it, or "". What
    came in before still starts a run."""
    if trigger.when is None or failed_looks < FAILURES_TO_TELL:
        return ""
    event = trigger.when.event
    return (
        f"The {event.source} can't be read, so nothing new is found. Check that {event.system} is "
        f"connected and that the {event.source} is still shared with it. What comes in meanwhile "
        "is not lost."
    )


def waits_words(trigger: Trigger, count: int, held_up: str) -> str:
    """What came in and has started nothing yet, and why, or ""."""
    if trigger.when is None or not count:
        return ""
    some = trigger.when.event.some(count)
    said = f"{some} {'waits' if count == 1 else 'wait'} for the next run."
    return f"{said} {WAITS_WORDS.get(held_up, '')}".strip()


def zone_problem(trigger: Trigger) -> str:
    """What to do about a stored time zone that is not known any more, or ""."""
    if trigger.schedule is None or trigger.schedule.zone is not None:
        return ""
    return (
        f"The time zone {trigger.schedule.timezone} isn't known here, so it can't run. Remove it "
        "and add it again with another one."
    )


def may_propose_words(
    agent: AgentVersion,
    tools: Mapping[str, ToolSpec],
    trigger: Trigger,
    approver: Callable[[str], str],
) -> str:
    """What this work may do besides posting, and who approves each of it."""
    may = proposable(agent, tools, trigger.owner)
    if not may:
        return "It can only post."
    said = [
        f"It may propose, and {approver(who)} approves: {', '.join(labels)}."
        for who, labels in labels_by_approver(may, tools).items()
    ]
    return " ".join(said)


def skipped_hour(trigger: Trigger, now: datetime) -> str:
    """The day on which daylight saving skips the time of this work, or ""."""
    day = None if trigger.schedule is None else trigger.schedule.skipped_day(now)
    if trigger.schedule is None or day is None:
        return ""
    return (
        f"The clocks there skip {trigger.schedule.time} on {day.day} {day:%B %Y}, so it doesn't "
        "run that day."
    )


def work_row(
    trigger: Trigger,
    state: store.TriggerState,
    newest: list[store.TriggerRun],
    now: datetime,
    name: Callable[[str], str],
    *,
    stopped: str = "",
    may_pause: bool = False,
    owners: tzinfo = UTC,
    watch: Standing = Standing(),  # noqa: B008 - frozen
    held_up: str = "",
) -> WorkRow:
    """Work in the published version. ``stopped`` is why it doesn't run now, ``owners`` the time
    zone of whoever set it up, ``held_up`` why what waits starts nothing."""
    paused = state.paused_reason is not None
    row = WorkRow(
        trigger,
        runs=tuple(run_row(run, trigger, now, owners) for run in newest),
        paused=paused,
        may_pause=may_pause,
        waits=waits_words(trigger, watch.waits, "" if paused or stopped else held_up),
    )
    if paused:
        why = pause_words(state, trigger, name, owners)
        return replace(row, state="Paused", tone="warn", why=why)
    if why := stopped or zone_problem(trigger):
        return replace(row, state="Not running", tone="warn", why=why)
    if why := unread_words(trigger, watch.failures):
        return replace(row, state="On", tone="warn", why=why)
    due = None if trigger.schedule is None else trigger.schedule.next_after(now)
    when = "" if due is None else f"{due:%A} {_when(due, due.tzinfo or UTC)}"
    return replace(row, state="On", tone="ok", next=when)


# --- the form that adds one ------------------------------------------------------------

_REGIONS = (
    "Africa",
    "America",
    "Antarctica",
    "Asia",
    "Atlantic",
    "Australia",
    "Europe",
    "Indian",
    "Pacific",
)


_known = cache(available_timezones)  # it reads the machine's files


@cache
def _zones() -> dict[str, tuple[str, ...]]:
    names = sorted(_known())
    regions = {r: tuple(n for n in names if n.startswith(f"{r}/")) for r in _REGIONS}
    return {"": ("UTC",), **{region: zones for region, zones in regions.items() if zones}}


def zone_choices(chosen: str) -> Mapping[str, tuple[str, ...]]:
    """The time zones to choose from, by region, with ``chosen`` among them if it is one."""
    zones = _zones()
    if chosen not in _known() or any(chosen in names for names in zones.values()):
        return zones
    return {**zones, "": (*zones[""], chosen)}


def happens_value(when: TriggerWhen) -> str:
    return f"{when.kind}:{when.source}"


def happens_choices(agent: AgentVersion) -> dict[str, str]:
    """What may start work of this agent: the form's value of each, to its words as plain text.
    Two sources of one kind that read the same carry their IDs."""
    found = watchable(agent.grants)
    names = Counter((when.kind, read_as(name)) for when, name in found)
    choices = {}
    for when, name in found:
        words = f"{when.event.words} {mark_hidden(' '.join(name.split()))}"
        twin = f" (ID {when.source})" if names[(when.kind, read_as(name))] > 1 else ""
        choices[happens_value(when)] = f"{words[:1].upper()}{words[1:]}{twin}"
    return choices


def happens_notes(agent: AgentVersion) -> dict[str, list[str]]:
    """What the form says of what counts, for each kind this agent has something of."""
    return {when.kind: when.event.notes for when, _ in watchable(agent.grants)}


@dataclass(frozen=True)
class WorkForm:
    """What somebody typed to add work, given back when it is refused with ``refusal``. Only what
    ``starts`` names is read: its days, time and zone, or what ``happens``."""

    days: tuple[str, ...] = ()
    time: str = ""
    timezone: str = ""
    place: str = ""  # a channel ID or ``DM``
    ask: str = ""
    refusal: str = ""
    starts: str = BY_SCHEDULE
    happens: str = ""  # a ``happens_value``

    def _when(self) -> dict[str, Any]:
        """The control plane refuses a source the agent doesn't use."""
        kind, _, source = self.happens.partition(":")
        if kind not in KINDS or not source:
            raise ConfigError("Choose what it waits for.")
        return {"when": {"kind": kind, "source": source}}

    def _schedule(self) -> dict[str, Any]:
        if not self.days:
            raise ConfigError("Choose at least one day.")
        time = self.time.zfill(5)
        if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", time, re.ASCII):
            raise ConfigError("Enter a time, such as 09:00.")
        if self.timezone not in _known():
            raise ConfigError("Choose a time zone.")
        return {
            "schedule": {
                "days": [day for day in WEEK if day in self.days],
                "time": time,
                "timezone": self.timezone,
            }
        }

    def entry(self) -> dict[str, Any]:
        """The new entry of a definition. The control plane writes its ID and owner."""
        starts = self._when() if self.starts == BY_EVENT else self._schedule()
        if not self.place:
            raise ConfigError("Choose where it posts.")
        if not self.ask.strip():
            raise ConfigError("Write what it should do.")
        if len(self.ask.strip()) > MAX_ASK:
            raise ConfigError(f"Write what it should do in at most {MAX_ASK:,} characters.")
        return {
            **starts,
            "ask": self.ask,
            **({} if self.place == DM else {"post_to": self.place}),
        }
