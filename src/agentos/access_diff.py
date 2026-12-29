"""What a version changes about who can reach what, compared with the published one.

An admin approves a version knowing what it adds. ``diff_access`` lists the grants and
audience that were added, removed or changed, and says whether the version *widens*
access: any new grant, a grant pointed at other properties, a new channel, direct
messages opened wider, guests let in, or an agent it may hand over to
answering in more places (``handover_reach``), or a second person who no longer has to
approve a change (``approver_changes``), or work it does by itself that is new or changed
(``trigger_changes``), or another agent it may ask (``partner_changes``). A widening
publish needs the approver's acknowledgement (``ControlPlane.publish_version``), which
names the published version the diff was computed against. Every publish names what was shown of the access: the widening
lines and where the version will answer (``AccessDiff.access_sha256``). With no published
version to compare with, everything the version grants and every place it answers is new, so
a first publish widens whenever it grants or reaches anything. An audience that closes direct messages to nobody says so plainly, with
the way to keep them open; that is a narrowing, not a widening.

It also lists the other settings that change what the agent does (its name, instructions,
limits and timers), which never widen access by themselves, and compares the instructions
line by line.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from difflib import SequenceMatcher
from functools import cached_property
from typing import Any

from agentos.audience import EffectiveAudience, effective_audience
from agentos.audit import canonical_sha256
from agentos.config import (
    EVERY_CHANGE,
    AgentsConfig,
    AgentVersion,
    DriveGrant,
    Grants,
    effective_actions,
)
from agentos.connectors.base import UnknownConnector
from agentos.connectors.manifest import (
    ToolSpec,
    access_words,
    is_custom_action,
    selectable_actions,
    tool_label,
)
from agentos.connectors.notion import normalize_id
from agentos.hidden_text import read_as
from agentos.proposals import labels_by_approver, proposable
from agentos.triggers import Trigger


class WideningNotAcknowledged(Exception):
    """A publish was refused because the version widens access and the approver did not say
    they had seen it."""


class AccessChanged(WideningNotAcknowledged):
    """A publish was refused because what the version widens, or where it will answer, is no
    longer what the approver was shown."""


# What identifies a grant: its kind, and its ID as it is compared.
GrantKey = tuple[str, str]


@dataclass
class AccessChange:
    """One line of the diff: ``kind`` is ``added``, ``removed`` or ``changed``."""

    kind: str
    what: str
    widens: bool
    channel: str | None = None  # the channel a line is about, for showing it by name
    # What was added or removed as a person says it. The ID stays in ``what``.
    plain: str = ""
    # The people, user groups and channels a line names by ID, for showing them by name.
    people: tuple[str, ...] = ()

    def text(self) -> str:
        return f"{self.kind}: {self.what}"


@dataclass(frozen=True)
class InstructionBlock:
    """Neighbouring lines of the comparison of instructions: ``kind`` is ``added``,
    ``removed``, ``same``, or ``skipped`` for unchanged lines left out (``text`` says how
    many)."""

    kind: str
    text: str


# Unchanged lines shown on each side of a change.
CONTEXT_LINES = 3


@dataclass
class AccessDiff:
    baseline: bool  # False when nothing is published to compare with
    # The published version number this was computed against, or "none". A publish names it.
    published: str = "none"
    changes: list[AccessChange] = field(default_factory=list)
    # The published and the new instructions; the same when nothing is published.
    prompts: tuple[str, str] = ("", "")
    reach: EffectiveAudience | None = None  # where the version will answer
    # Whether the widening or the reach also follows from other agents or the tenant's channels,
    # which change without this version or the published one changing.
    depends_on_others: bool = False
    # The published agents that may ask this one, by ID, with their names.
    asked_by: dict[str, str] = field(default_factory=dict)
    # The grants of either version whose name another one of them shares (see ``same_name``).
    same_name: dict[GrantKey, str] = field(default_factory=dict)

    @cached_property
    def instructions(self) -> list[InstructionBlock]:
        """The instructions compared with the published ones, empty when they are the same or
        nothing is published. Worked out when a page shows it, not for a publish."""
        return diff_instructions(*self.prompts)

    @property
    def widens(self) -> bool:
        return any(c.widens for c in self.changes)

    @property
    def access_sha256(self) -> str:
        """Names the widening lines, the reach and the agents that ask this one, as an approver
        was shown them, so a publish can tell whether they still hold."""
        lines = sorted([c.kind, c.what] for c in self.changes if c.widens)
        asked_by = [sorted(self.asked_by)] if self.asked_by else []
        return canonical_sha256([lines, self.reach_shown(), *asked_by])

    def reach_shown(self) -> dict[str, Any] | None:
        """``reach`` as plain values. The mapped channels count only for an agent that answers
        in every other one."""
        r = self.reach
        if r is None:
            return None
        return {
            "channels": sorted(r.channels),
            "dm_everyone": r.dm_everyone,
            "dm_user_groups": sorted(r.dm_user_groups),
            "guests": r.guests,
            "every_channel_except": sorted(r.mapped) if r.any_unmapped_channel else None,
        }


_DRIVE_KIND_LABELS = {
    "folder": "drive folder",
    "file": "drive file",
    "shared_drive": "drive shared drive",
    "sheet": "drive sheet",
    "template": "drive template",
    "slides_template": "drive slides template",
    "section": "drive section",
}


_SAID = {
    "database": "Notion list",
    "page": "Notion page and all under it",
    "drive folder": "Google Drive folder and all in it",
    "drive file": "Google Drive file",
    "drive shared drive": "Google shared drive and all in it",
    "drive sheet": "Google Sheet",
    "drive template": "Google Doc template",
    "drive slides template": "Google Slides template",
    "drive section": "section of a Google Doc",
    "calendar": "Google calendar",
    "form": "Google Form",
}


_NOUNS = {
    "database": "list",
    "page": "page",
    "drive folder": "folder",
    "drive file": "file",
    "drive shared drive": "shared drive",
    "drive sheet": "Sheet",
    "drive template": "template",
    "drive slides template": "template",
    "drive section": "section",
    "calendar": "calendar",
    "form": "form",
}


_SYSTEMS = {
    "database": "notion",
    "page": "notion",
    **dict.fromkeys(_DRIVE_KIND_LABELS.values(), "drive"),
    "calendar": "calendar",
    "form": "drive",
}

# What an approver is told of every form an agent gets.
FORM_WARNING = "Can read every answer to this form. Answers can hold personal data."


def _system(kind: str) -> str:
    """The connector a kind of grant belongs to: all of Google Drive's kinds are one."""
    if kind not in _SYSTEMS:
        raise UnknownConnector(f"no connector has a grant of kind '{kind}'")
    return _SYSTEMS[kind]


def _said(key: GrantKey, label: str, twins: dict[GrantKey, str], swapped: set[GrantKey]) -> str:
    """An added or removed grant in words. ``swapped`` are the added and removed grants of a
    system that has both: a name alone can look like the other one's, so each shows its ID."""
    said = f"{_SAID[key[0]]} '{label}'"
    if key[0] == "calendar":
        # Its ID is an address a person can read, so it is always shown.
        return f"{said} ({key[1]})"
    other = {nid for kind, nid in swapped - {key} if _system(kind) == _system(key[0])}
    if key in swapped and key[1] in other:
        return f"{said}, the same item, given in another way (ID {key[1]})"
    if key in twins:
        return f"{said}, a different {twins[key]} with the same name (ID {key[1]})"
    return f"{said} (ID {key[1]})" if key in swapped else said


def drive_key(grant: DriveGrant) -> GrantKey:
    kind = f"{grant.file_type}_{grant.kind}" if grant.file_type else grant.kind
    return _DRIVE_KIND_LABELS[kind], grant.id


def same_name(*agents: AgentVersion) -> dict[GrantKey, str]:
    """The grants of these versions that read the same as a different item of the same system,
    each with what to call it: its kind's noun, or "item" across kinds. Only their IDs tell
    them apart."""
    named: dict[tuple[str, str], set[GrantKey]] = {}
    for agent in agents:
        for key, (label, _) in _grants(agent).items():
            named.setdefault((_system(key[0]), read_as(label)), set()).add(key)
    twins = {}
    for keys in named.values():
        for key in keys:
            others = {kind for kind, nid in keys if nid != key[1]}
            if others:
                twins[key] = _NOUNS[key[0]] if others == {key[0]} else "item"
    return twins


# What a grant is pointed at: what an approver calls each part -> (what identifies it, its name).
# A part that is a list is identified by the values themselves, not by the text that shows them.
_Mapping = dict[str, tuple[Any, str]]
_Moved = list[tuple[str, tuple[Any, str], tuple[Any, str]]]


def listed(values: tuple[str, ...]) -> str:
    """``values`` as text. One that could read as two, as none, or as
    another once a page folds its spaces, is quoted."""
    return ", ".join(
        json.dumps(v, ensure_ascii=False)
        if v != " ".join(v.split()) or not v or set(v) & set(',"')
        else v
        for v in values
    )


def _grants(agent: AgentVersion) -> dict[GrantKey, tuple[str, _Mapping]]:
    """(kind, normalised ID) -> (label, mapping) of every grant."""
    found: dict[GrantKey, tuple[str, _Mapping]] = {}
    for db in agent.grants.notion_databases:
        # A property is identified by its ID, so a renamed column is no change.
        columns = {
            "title column": (db.title_prop_id, db.title_prop),
            "status column": (db.status_prop_id, db.status_prop),
            "requested-by column": (db.requested_by_prop_id, db.requested_by_prop),
            "request ID column": (db.request_id_prop_id, db.request_id_prop),
            "assignee column": (db.assignee_prop_id, db.assignee_prop),
        }
        mapping = {part: (prop_id or name, name) for part, (prop_id, name) in columns.items()}
        found["database", normalize_id(db.id)] = (db.name, mapping)
    for page in agent.grants.notion_pages:
        found["page", normalize_id(page.id)] = (page.name, {})
    for grant in agent.grants.drive:
        # Pointing a write elsewhere (another tab, folder, blank or heading) is a widening
        # the approver sees (D-50).
        parts: dict[str, Any] = {}
        if grant.kind == "sheet":
            parts = {"tab": grant.tab, "columns": tuple(grant.columns)}
        elif grant.kind == "template":
            parts = {
                "folder": grant.folder_id,
                "shared drive": grant.drive_id,
                "blanks": tuple(grant.blanks),
            }
        elif grant.kind == "section":
            parts = {"heading": grant.heading}
        mapping = {
            part: (value, listed(value) if isinstance(value, tuple) else value)
            for part, value in parts.items()
        }
        found[drive_key(grant)] = (grant.name, mapping)
    for calendar in agent.grants.calendars:
        found["calendar", calendar.id] = (calendar.name, {})
    for form in agent.grants.forms:
        found["form", form.id] = (form.name, {})
    return found


def grants_beyond(
    old: AgentVersion | None, new: AgentVersion, tools: Mapping[str, ToolSpec]
) -> dict[tuple[str, str], str]:
    """(kind, normalised ID) -> label of every grant ``new`` has and ``old`` has not, or has
    pointed elsewhere. A Notion kind is ``database`` or ``page``, Calendar's is ``calendar``,
    a Google Form's ``form``; the others are Drive's. An action of a system the tenant
    connected itself is one too, of kind ``action``: it works on no grant of ours."""
    before = {} if old is None else _grants(old)
    had = frozenset() if old is None else effective_actions(old)
    return {
        key: label
        for key, (label, mapping) in _grants(new).items()
        if key not in before or _moved(before[key][1], mapping)
    } | {
        ("action", name): tool_label(tools, name)
        for name in sorted(effective_actions(new) - had)
        if is_custom_action(name)
    }


def _moved(old: _Mapping, new: _Mapping) -> _Moved:
    """The parts that are pointed elsewhere: (part, what it was, what it is)."""
    return [(part, old[part], now) for part, now in new.items() if old[part][0] != now[0]]


def _mapping_changes(moved: _Moved) -> str:
    changes = []
    for part, (old_key, old_name), (key, name) in moved:
        if name == old_name:
            changes.append(f"{part} is another '{name}' (ID {key}, was {old_key})")
        else:
            changes.append(f"{part} is '{name or 'none'}' (was '{old_name or 'none'}')")
    return ", ".join(changes)


def _place(noun: str, nid: str, names: dict[str, str]) -> str:
    """A folder or shared drive, by the name it is granted under when there is one."""
    if not nid:
        return f"no {noun}"
    if nid in names:
        return f"'{names[nid]}' (ID {nid})"
    return f"the {noun} with the ID {nid}"


def _value(name: str) -> str:
    return f"'{name}'" if name else "nothing"


def _column(key: str, name: str) -> str:
    if not name:
        return "nothing"
    return f"'{name}'" if key == name else f"'{name}' (ID {key})"


def _pointed_words(
    kind: str,
    grant: str,
    moved: _Moved,
    names: dict[str, str],
) -> str:
    """``_mapping_changes`` as a person says it. ``grant`` is the quoted name of the grant and
    ``names`` the granted folders and shared drives."""
    said = []
    files = "decks" if kind == "drive slides template" else "Docs"
    for part, (old_key, old_name), (key, name) in moved:
        if part == "folder":
            now, was = _place("folder", key, names), _place("folder", old_key, names)
            said.append(f"New {files} from {grant} go in {now}, before in {was}")
        elif part == "shared drive":
            now, was = (
                _place("shared drive", nid, names) if nid else "a shared drive not read yet"
                for nid in (key, old_key)
            )
            said.append(f"New {files} from {grant} are in {now}, before in {was}")
        elif part == "blanks":
            said.append(f"In {grant} it fills in {_value(name)}, before {_value(old_name)}")
        elif part == "tab":
            now, was = _value(name), _value(old_name)
            said.append(f"New rows in {grant} go in the tab {now}, before in {was}")
        elif part == "columns" and kind == "drive sheet":
            now, was = (
                f"the columns '{n}'" if n else "columns not read yet" for n in (name, old_name)
            )
            said.append(f"New rows in {grant} fill {now}, before {was}")
        elif part == "heading":
            now, was = _value(name), _value(old_name)
            said.append(f"In {grant} it may replace the section under {now}, before under {was}")
        else:
            now, was = _column(key, name), _column(old_key, old_name)
            said.append(f"In the list {grant}, the {part} is {now}, before {was}")
    return "; ".join(said)


# About how many steps one comparison may take: 0.1 s at most, so a page never waits on it.
MAX_COMPARE_STEPS = 4_000_000


def _too_much_work(before: list[str], after: list[str]) -> bool:
    """Whether comparing these lines could take long. ``SequenceMatcher`` looks at every pair
    of equal lines once per block it finds, so many repeated lines cost far more than their
    number. It skips the very common lines of a long text, so those are not counted."""
    counts = Counter(after)
    if len(after) >= 200:
        common = len(after) // 100 + 1
        counts = Counter({line: n for line, n in counts.items() if n <= common})
    pairs = sum(counts[line] for line in before)
    return min(len(before), len(after)) * (len(before) + pairs) > MAX_COMPARE_STEPS


def _opcodes(before: list[str], after: list[str]) -> list[tuple[str, int, int, int, int]]:
    """How ``before`` becomes ``after``, as ``SequenceMatcher.get_opcodes`` says it, in bounded
    time: past the limit, all between the common start and end is replaced."""
    most = min(len(before), len(after))
    start = 0
    while start < most and before[start] == after[start]:
        start += 1
    end = 0
    while end < most - start and before[-1 - end] == after[-1 - end]:
        end += 1
    old, new = before[start : len(before) - end], after[start : len(after) - end]
    if _too_much_work(old, new):
        middle = [("replace", 0, len(old), 0, len(new))]
    else:
        middle = SequenceMatcher(None, old, new).get_opcodes()
    codes = [
        (tag, i1 + start, i2 + start, j1 + start, j2 + start) for tag, i1, i2, j1, j2 in middle
    ]
    codes.insert(0, ("equal", 0, start, 0, start))
    codes.append(("equal", len(before) - end, len(before), len(after) - end, len(after)))
    return codes


def diff_instructions(old: str, new: str) -> list[InstructionBlock]:
    """Every added and removed line, with three unchanged lines around each change."""
    if old == new:
        return []
    # Split on line feeds only, so a change to any other character shows as a changed line.
    before, after = old.split("\n"), new.split("\n")
    blocks: list[InstructionBlock] = []

    def show(kind: str, lines: list[str]) -> None:
        if lines:
            blocks.append(InstructionBlock(kind, "\n".join(lines)))

    codes = [code for code in _opcodes(before, after) if code[1] < code[2] or code[3] < code[4]]
    for n, (tag, i1, i2, j1, j2) in enumerate(codes):
        if tag != "equal":
            show("removed", before[i1:i2])
            show("added", after[j1:j2])
            continue
        head = CONTEXT_LINES if n > 0 else 0
        tail = CONTEXT_LINES if n < len(codes) - 1 else 0
        left_out = i2 - i1 - head - tail
        if left_out <= 0:
            show("same", before[i1:i2])
            continue
        show("same", before[i1 : i1 + head])
        what = "1 unchanged line" if left_out == 1 else f"{left_out} unchanged lines"
        blocks.append(InstructionBlock("skipped", what))
        show("same", before[i2 - tail : i2])
    return blocks


def _settings(agent: AgentVersion, twins: dict[GrantKey, str]) -> dict[Any, tuple[str, Any]]:
    """What an approver calls each setting that changes what the agent does, and its value.
    The grants, actions and audience are compared on their own; ``team`` only labels cost."""
    follow_up, approval = agent.follow_up, agent.approval
    values = {
        "name": agent.name,
        "what it is for": agent.description,
        "agents it may hand over to": ", ".join(agent.specialists),
        "most steps in one reply": agent.max_steps,
        "most changes it may start in one reply": agent.max_writes_per_turn,
        "hours until an unanswered approval expires": approval.expires_after_hours,
        "hours until an approval reminder": approval.reminder_after_hours,
        "minutes between checks of a request": follow_up.poll_interval_minutes,
        "days without change before a request is stale": follow_up.stale_after_days,
        "most days it follows a request": follow_up.max_watch_days,
        "offers to nudge the assignee": "yes" if follow_up.nudge else "no",
        "most nudges for one request": follow_up.max_nudges,
    }
    settings: dict[Any, tuple[str, Any]] = {label: (label, v) for label, v in values.items()}

    def named(key: GrantKey, label: str) -> str:
        return f"'{label}' (ID {key[1]})" if key in twins else f"'{label}'"

    # Settings of one grant that are not what it is pointed at.
    for db in agent.grants.notion_databases:
        which = named(("database", normalize_id(db.id)), db.name)
        label = f"statuses that count as done in {which}"
        settings["done", normalize_id(db.id)] = (label, tuple(db.done_values))
    for grant in agent.grants.drive:
        if grant.kind == "sheet":
            # A grant from before the place was recorded means row 1, column A.
            place = f"{grant.first_column or 'A'}{grant.header_row or 1}"
            settings["header", grant.id] = (
                f"where the header of sheet {named(drive_key(grant), grant.name)} starts",
                place,
            )
        elif grant.kind == "section":
            which = named(drive_key(grant), grant.name)
            label = f"style that marks the heading of section {which}"
            settings["marker", grant.id] = (label, grant.marker)
    for calendar in agent.grants.calendars:
        which = named(("calendar", calendar.id), calendar.name)
        settings["zone", calendar.id] = (f"time zone of calendar {which}", calendar.time_zone)
    return settings


def _setting_changes(
    old: AgentVersion | None, new: AgentVersion, twins: dict[GrantKey, str]
) -> list[AccessChange]:
    """The settings that differ, or that come with a new grant; all of them for a first
    version (``old`` None)."""
    changes = []
    if old is not None and old.system_prompt != new.system_prompt:
        changes.append(AccessChange("changed", "what it is told to do (its instructions)", False))
    before = {} if old is None else _settings(old, twins)
    for key, (label, now) in _settings(new, twins).items():
        if key not in before:
            if now not in ("", None, ()):
                changes.append(AccessChange("added", f"{label}: {_or_none(now)}", False))
        elif before[key][1] != now:
            was = before[key][1]
            text = f"{label}: now {_or_none(now)} (was {_or_none(was)})"
            changes.append(AccessChange("changed", text, False))
    return changes


def _or_none(value: Any) -> Any:
    if isinstance(value, tuple):
        value = listed(value)
    return "none" if value == "" else value


def handover_reach(
    new: AgentVersion, config: AgentsConfig, published: dict[str, AgentVersion]
) -> list[AccessChange]:
    """Where agents ``new`` may hand over to will also answer once it is published.

    An agent with no audience of its own answers wherever a front door that lists it does, so
    publishing the front door widens that agent without a version of its own to approve."""
    changes = []
    then = {**published, new.agent_id: new}
    for specialist_id in dict.fromkeys(new.specialists):
        specialist = published.get(specialist_id)
        if specialist is None or specialist_id == new.agent_id:
            continue  # the publish refuses it
        now = effective_audience(specialist, config, published)
        after = effective_audience(specialist, config, then)
        who = f"agent '{specialist_id}', which this one may hand over to, will also answer in"
        changes += [
            AccessChange("added", f"{who} channel {channel}", True, channel)
            for channel in sorted(set(after.channels) - set(now.channels))
        ]
        if after.any_unmapped_channel and not now.any_unmapped_channel:
            changes.append(
                AccessChange("added", f"{who} every channel the tenant file does not map", True)
            )
    return changes


READ_ALONG = "People who read along in its channels, guests too, see those answers."


def partner_changes(
    old: AgentVersion | None,
    new: AgentVersion,
    published: Mapping[str, AgentVersion],
    was: EffectiveAudience | None,
    reach: EffectiveAudience,
    names: Mapping[str, str],
) -> list[AccessChange]:
    """The agents this one may ask that are new or gone, and those it keeps when it answers more
    people, or in more places, than it did (``was``). Either is more access: people get what that
    agent can read. ``what`` carries its published version, so an approval holds only for the one
    that was shown. ``names`` are those the reader may see."""
    before, after = () if old is None else old.partners, new.partners
    read_along = f" {READ_ALONG}" if reach.channels or reach.any_unmapped_channel else ""
    opened = was is not None and (
        bool(set(reach.channels) - set(was.channels))
        or (reach.any_unmapped_channel and not was.any_unmapped_channel)
        or (reach.guests and not was.guests)
        or (reach.dm_everyone and not was.dm_everyone)
        or (not was.dm_everyone and bool(set(reach.dm_user_groups) - set(was.dm_user_groups)))
    )
    changes = []
    for partner in after:
        if partner not in before or opened:
            on = published.get(partner)
            version = "not on" if on is None else f"version {on.version}"
            who = f"{names[partner]} ({partner})" if partner in names else f"agent '{partner}'"
            changes.append(
                AccessChange(
                    "added" if partner not in before else "changed",
                    f"may ask agent '{partner}' ({version}) and use what it can read.{read_along}",
                    True,
                    plain=f"May ask {who} and use what that agent can read.{read_along}",
                )
            )
    for partner in before:
        if partner not in after:
            who = f"{names[partner]} ({partner})" if partner in names else f"agent '{partner}'"
            what = f"may ask agent '{partner}'"
            changes.append(AccessChange("removed", what, False, plain=f"May ask {who}"))
    return changes


def approver_changes(
    old: dict[str, str], new: dict[str, str], tools: Mapping[str, ToolSpec]
) -> list[AccessChange]:
    """Who else must approve what the agent changes. One who no longer must, or another one,
    counts as more access: the change can be made without the person who had to agree."""
    changes = []
    for action in sorted({*old, *new}):
        was = old.get(action) or old.get(EVERY_CHANGE, "")
        now = new.get(action) or new.get(EVERY_CHANGE, "")
        if was == now:
            continue
        what = "every change" if action == EVERY_CHANGE else f"'{tool_label(tools, action)}'"
        if not was:
            changes.append(
                AccessChange("added", f"{now} must approve {what}", False, people=(now,))
            )
        elif not now:
            changes.append(
                AccessChange("removed", f"{was} must approve {what}", True, people=(was,))
            )
        else:
            text = f"{now} must approve {what}, before it was {was}"
            changes.append(AccessChange("changed", text, True, people=(now, was)))
    return changes


def _trigger_place(trigger: Trigger) -> str:
    if trigger.post_to:
        return f"posted in {trigger.post_to}"
    return "sent to that person by direct message"


def _starts(agent: AgentVersion, trigger: Trigger, twins: Mapping[GrantKey, str]) -> str:
    said = agent.starts_words(trigger, str)
    if trigger.when is None:
        return said
    twin = next((k for k in twins if trigger.when.watches(k[1])), None)
    named = said if twin is None else f"{said} (ID {twin[1]})"
    event = trigger.when.event
    left_out = [f"not for {event.not_ours}" if event.not_ours else "", event.unwatched]
    said_out = "; ".join(filter(None, left_out))
    return f"{named} ({said_out})" if said_out else named


def trigger_changes(old: AgentVersion | None, new: AgentVersion) -> list[AccessChange]:
    """What the agent does by itself: when, for whom, where and what. Nobody is asked before
    such a run, so any of the four that is new counts as more access."""
    before_it = new if old is None else old
    twins = same_name(before_it, new)

    def line(kind: str, widens: bool, trigger: Trigger, was: Trigger) -> AccessChange:
        now_in, was_in = (old if kind == "removed" else new), (new if kind == "added" else old)
        assert now_in is not None and was_in is not None
        parts = [
            (
                f"by itself {_starts(now_in, trigger, twins)}",
                f"by itself {_starts(was_in, was, twins)}",
            ),
            (f"set up by {trigger.owner}", f"set up by {was.owner}"),
            (_trigger_place(trigger), _trigger_place(was)),
            (f"what it does: {trigger.ask}", f"what it does: {was.ask}"),
        ]
        said = [now if now == then else f"{now} (before: {then})" for now, then in parts]
        named = dict.fromkeys((trigger.owner, was.owner, trigger.post_to, was.post_to))
        return AccessChange(kind, ", ".join(said), widens, people=tuple(i for i in named if i))

    before = {} if old is None else {t.trigger_id: t for t in old.triggers}
    after = {t.trigger_id: t for t in new.triggers}
    changes = []
    for trigger_id, trigger in after.items():
        was = before.get(trigger_id)
        if was is None:
            changes.append(line("added", True, trigger, trigger))
        elif was != trigger:
            changes.append(line("changed", True, trigger, was))
    changes += [line("removed", False, t, t) for i, t in before.items() if i not in after]
    return changes


def proposal_changes(
    old: AgentVersion | None, new: AgentVersion, tools: Mapping[str, ToolSpec]
) -> list[AccessChange]:
    """What the agent may propose by itself, and to whom. An action or an approver that is new
    there counts as more access: the change then starts with nobody asking for it."""

    def by_itself(agent: AgentVersion | None) -> dict[str, str]:
        found: dict[str, str] = {}
        for trigger in () if agent is None else agent.triggers:
            found |= proposable(agent, tools, trigger.owner)
        return found

    was, now = by_itself(old), by_itself(new)

    def lines(kind: str, may: dict[str, str], widens: bool) -> list[AccessChange]:
        return [
            AccessChange(
                kind,
                f"by itself it may propose, and {who} approves: {', '.join(labels)}",
                widens,
                people=(who,),
            )
            for who, labels in labels_by_approver(may, tools).items()
        ]

    changes = lines("added", {a: who for a, who in now.items() if a not in was}, True)
    changes += lines("changed", {a: w for a, w in now.items() if was.get(a, w) != w}, True)
    changes += lines("removed", {a: who for a, who in was.items() if a not in now}, False)
    if new.triggers and not now and (was or old is None or not old.triggers):
        changes.append(AccessChange("added", "by itself it can only post", False))
    return changes


def diff_access(
    old: AgentVersion | None,
    new: AgentVersion,
    old_audience: EffectiveAudience | None,
    new_audience: EffectiveAudience,
    tools: Mapping[str, ToolSpec],
) -> AccessDiff:
    baseline = old is not None and old_audience is not None
    if old is None or old_audience is None:
        # Nothing published: everything the version grants and every place it answers is new.
        old = replace(new, grants=Grants(), actions=frozenset())
        old_audience = EffectiveAudience(True, (), False, (), False)
    changes: list[AccessChange] = []
    before, after = _grants(old), _grants(new)
    twins = same_name(old, new)

    folders = {
        g.id: g.name
        for agent in (old, new)
        for g in agent.grants.drive
        if g.kind in ("folder", "shared_drive")
    }
    added, removed = after.keys() - before.keys(), before.keys() - after.keys()
    both = {_system(k) for k, _ in added} & {_system(k) for k, _ in removed}
    swapped = {key for key in added | removed if _system(key[0]) in both}
    for key, (label, mapping) in after.items():
        kind, nid = key
        if key not in before:
            plain = _said(key, label, twins, swapped)
            if kind == "form":
                plain = f"{plain}. {FORM_WARNING}"
            changes.append(
                AccessChange("added", f"{kind} grant '{label}' ({nid})", True, plain=plain)
            )
            continue
        old_label, old_mapping = before[key]
        if moved := _moved(old_mapping, mapping):
            changes.append(
                AccessChange(
                    "changed",
                    f"{kind} grant '{label}' ({nid}): {_mapping_changes(moved)}",
                    True,
                    plain=_pointed_words(kind, f"'{label}' (ID {nid})", moved, folders),
                )
            )
        if old_label != label:
            changes.append(
                AccessChange(
                    "changed",
                    f"{kind} grant ({nid}) is now labelled '{label}' (was '{old_label}')",
                    False,
                    plain=f"'{old_label}' is now called '{label}' here (ID {nid})",
                )
            )
    for key, (label, _) in before.items():
        if key not in after:
            what = f"{key[0]} grant '{label}' ({key[1]})"
            plain = _said(key, label, twins, swapped)
            changes.append(AccessChange("removed", what, False, plain=plain))

    # Compared as effective actions, so a legacy version and an explicit list equal to what
    # it offered show no change (D-52).
    old_actions, new_actions = effective_actions(old), effective_actions(new)
    described = selectable_actions(tools)
    for service, specs in described.items():
        for spec in specs:
            if spec.name in new_actions and spec.name not in old_actions:
                changes.append(
                    AccessChange(
                        "added",
                        f"action {service}: {spec.label}",
                        True,
                        plain=access_words(spec),
                    )
                )
            elif spec.name in old_actions and spec.name not in new_actions:
                changes.append(
                    AccessChange(
                        "removed",
                        f"action {service}: {spec.label}",
                        False,
                        plain=access_words(spec),
                    )
                )

    # An action nothing describes, such as one whose system was disconnected, is never left
    # out: a new one counts as wider access.
    nameless = (old_actions ^ new_actions) - {s.name for specs in described.values() for s in specs}
    for name in sorted(nameless):
        is_new = name in new_actions
        what = f"action {name}"
        plain = f"'{tool_label(tools, name)}'"
        changes.append(AccessChange("added" if is_new else "removed", what, is_new, plain=plain))

    for channel in sorted(set(new_audience.channels) - set(old_audience.channels)):
        changes.append(AccessChange("added", f"channel {channel}", True, channel))
    for channel in sorted(set(old_audience.channels) - set(new_audience.channels)):
        changes.append(AccessChange("removed", f"channel {channel}", False, channel))
    if new_audience.any_unmapped_channel != old_audience.any_unmapped_channel:
        wider = new_audience.any_unmapped_channel
        kind = "added" if wider else "removed"
        changes.append(AccessChange(kind, "every channel the tenant file does not map", wider))
    dm_closed = not new_audience.dm_everyone and not new_audience.dm_user_groups
    if dm_closed and (old_audience.dm_everyone or old_audience.dm_user_groups or not baseline):
        # An audience that omits dm closes direct messages to nobody; say so plainly,
        # with the way to keep them open, rather than as a technical comparison.
        changes.append(
            AccessChange(
                "changed",
                "direct messages: nobody (add dm: everyone to keep them open)",
                False,
                plain="Nobody can use it by direct message",
            )
        )
    elif new_audience.dm_everyone != old_audience.dm_everyone:
        wider = new_audience.dm_everyone
        changes.append(
            AccessChange(
                "changed",
                "direct messages are open to everyone"
                if wider
                else "direct messages no longer open to everyone",
                wider,
            )
        )
    if not old_audience.dm_everyone:
        for group in sorted(set(new_audience.dm_user_groups) - set(old_audience.dm_user_groups)):
            changes.append(AccessChange("added", f"direct messages for user group {group}", True))
    if not new_audience.dm_everyone and not dm_closed:
        for group in sorted(set(old_audience.dm_user_groups) - set(new_audience.dm_user_groups)):
            changes.append(
                AccessChange("removed", f"direct messages for user group {group}", False)
            )
    if new_audience.guests != old_audience.guests:
        changes.append(
            AccessChange(
                "changed",
                "guests allowed" if new_audience.guests else "guests no longer allowed",
                new_audience.guests,
            )
        )
    changes += approver_changes(
        old.approval.approvers if baseline else {}, new.approval.approvers, tools
    )
    changes += trigger_changes(old if baseline else None, new)
    changes += proposal_changes(old if baseline else None, new, tools)
    changes += _setting_changes(old if baseline else None, new, twins)
    return AccessDiff(
        baseline=baseline,
        changes=changes,
        prompts=(old.system_prompt, new.system_prompt),
        same_name=twins,
    )
